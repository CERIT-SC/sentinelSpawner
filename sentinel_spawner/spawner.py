import asyncio
from functools import partial
import json
import re
import time
from typing import Optional

from tornado.web import HTTPError
from kubernetes_asyncio.client.exceptions import ApiException
from kubespawner import KubeSpawner
from jupyterhub.utils import exponential_backoff

from .prometheus_utils import get_cluster_resource_state
from .prompting_utils import chat_with_model
from .config import SUPPORT_EMAIL

CONTACT = (
    f"If this issue persists, please contact support at {SUPPORT_EMAIL}."
    if SUPPORT_EMAIL
    else ""
)
GENERAL_INFO = (
    f'{CONTACT} To try again, click the "Home" button and try spawning a new notebook.'
)


class HubHTTPError(HTTPError):
    """
    Tornado's HTTPError extended to include an HTML message to be displayed in the JupyterHub interface.
    The `jupyterhub_html_message` attribute can be used by JupyterHub to directly format the html displayed on the page.

    Attributes:
        status_code (int): HTTP status code.
        log_message (Optional[str]): Optional log message for server logs.
        html_message (str): HTML-formatted message for JupyterHub interface.
    """

    def __init__(self, status_code: int, log_message: Optional[str], html_message: str):
        super().__init__(status_code, log_message)
        self.jupyterhub_html_message = html_message


class SentinelSpawner(KubeSpawner):
    """A KubeSpawner subclass that monitors pod events during spawn
    to detect unrecoverable errors and provide detailed feedback to users.

    Attributes:
        _fatal_spawn_error (Optional[HubHTTPError]): If an unrecoverable error is
            detected during event monitoring, this attribute holds the corresponding
            HubHTTPError to be raised after spawn is stopped.
    """

    _fatal_spawn_error: Optional[HubHTTPError] = None

    async def start(self):
        """Starts the pod with concurrent monitoring of pod events for unrecoverable errors."""
        try:
            self.log.info(
                f"[SentinelSpawner] Spawn starting for pod {self.pod_name}... in namespace {self.namespace}"
            )
            spawn_task = super().start()
            monitor_task = asyncio.create_task(self._check_pod_events_for_errors())

            done, pending = await asyncio.wait(
                [spawn_task, monitor_task],
                return_when=asyncio.FIRST_COMPLETED,
            )

            self.log.debug(f"[SentinelSpawner] Pending tasks: {pending}")
            for task in pending:
                task.cancel()

            if self._fatal_spawn_error:
                await self.stop(now=True)
                raise self._fatal_spawn_error

            return await done.pop()

        except ApiException as e:
            # Handle "Quota exceeded" error directly by catching Kubernetes 403 ApiException
            if e.status == 403:
                self.log.error(
                    f"[SentinelSpawner] Notebook spawn failed due to exceeded quota: {e}"
                )
                quota_info = self._handle_quota_exceedance(e)
                self.log.info(
                    f"[SentinelSpawner] Quota exception details: {quota_info}"
                )
                user_message = self._format_quota_exceeded_message(quota_info)

                raise HubHTTPError(
                    403,
                    f"Notebook failed to start: User resource quota has been exceeded: {e}",
                    user_message,
                )

        except HubHTTPError as e:
            # Reraise HubHTTPError to be handled by JupyterHub
            self.log.error(
                f"[SentinelSpawner] Notebook spawn failed with HubHTTPError: {e.log_message}"
            )
            raise e

        except Exception as e:
            # Handle any other unexpected exceptions and reraise with generic HTTP 500 error
            # (avoids leaking internal details, also JupyterHub only displays HTTPError exceptions properly)
            self.log.error(
                f"[SentinelSpawner] Notebook spawn failed unexpectedly. Final exception: {e} Event log: {self.events}"
            )
            raise (
                e
                if isinstance(e, HTTPError)
                else HubHTTPError(
                    500,
                    html_message=f"Notebook failed to start due to an unexpected error.<br>"
                    f"{GENERAL_INFO}",
                )
            )

    async def progress(self):
        """Delays progress reporting until the first event is available for the self.events
        filtering."""
        # Only delay when some events already exist (to avoid deadlock on first spawn)
        if self.events:
            while self._last_event is None:
                await asyncio.sleep(0.1)

        async for event in super().progress():
            yield event

    async def stop(self, now: bool = False) -> None:
        """Stops the pod and delete associated events in the background."""
        # Stop the pod first (await ensures proper pod deletion)
        self.log.info(
            f"[SentinelSpawner] Stopping pod {self.pod_name} in namespace {self.namespace}..."
        )
        await super().stop(now=now)

        events = self.events
        if not events:
            return  # nothing to clean up

        # Define a coroutine to delete a single event with retries
        async def delete_event(event):
            event_name = event["metadata"]["name"]
            try:
                await exponential_backoff(
                    partial(
                        self._make_delete_event_request,
                        event_name,
                        self.k8s_api_request_timeout,
                    ),
                    f"Could not delete event '{event_name}'",
                    timeout=self.k8s_api_request_retry_timeout,
                )
            except Exception as e:
                self.log.warning(f"Failed to delete event '{event_name}': {e}")

        self.log.info(
            f"[SentinelSpawner] Deleting {len(events)} events associated with pod {self.pod_name}..."
        )
        await asyncio.gather(*(delete_event(e) for e in events))

    async def _make_delete_event_request(
        self, event_name: str, request_timeout: int
    ) -> bool:
        """
        Makes an HTTP request to delete the given event.

        Designed to be used with exponential_backoff, so returns
        True / False on success / failure

        Modeled after KubeSpawner's `_make_delete_pvc_request`.
        """
        self.log.info(
            f"[SentinelSpawner] Deleting event '{event_name}' in namespace '{self.namespace}'..."
        )
        try:
            await asyncio.wait_for(
                self.api.delete_namespaced_event(
                    name=event_name, namespace=self.namespace
                ),
                request_timeout,
            )
            return True
        except asyncio.TimeoutError:
            return False
        except ApiException as e:
            if e.status == 404:
                self.log.warning(
                    f"[SentinelSpawner] Event '{event_name}' not found for deletion. Assuming already deleted."
                )
                # If there is no such event, consider it deleted
                return True
            else:
                raise

    async def _check_pod_events_for_errors(self, timeout=30) -> None:
        """
        Monitors the pod's Kubernetes events for unrecoverable errors during the spawn process.
        If such an error is detected, it sets the `_fatal_spawn_error` attribute with the corresponding
        `HubHTTPError` to be raised after spawn is stopped.

        Args:
            timeout (int): Maximum time in seconds to monitor events.
        """
        start_time = time.time()
        await asyncio.sleep(5)  # Initial delay to allow pod creation

        self.log.info(
            f"[SentinelSpawner] Watching events for pod '{self.pod_name}' in namespace '{self.namespace}'..."
        )

        while time.time() - start_time < timeout:
            try:
                for event in self.events:
                    reason = event.get("reason")
                    message = event.get("message")
                    self.log.debug(f"[SentinelSpawner] {reason} {message}")

                    error = await self._detect_unrecoverable_error(reason, message)
                    if error:
                        self._fatal_spawn_error = error
                        self.log.error(
                            f"[SentinelSpawner] Event indicates unrecoverable error:\nReason: {reason}\nMessage: {message}"
                        )
                        self.log.info(
                            "[SentinelSpawner] Event monitoring finished after finding an unrecoverable error."
                        )
                        return

                await asyncio.sleep(2)

            except asyncio.CancelledError:
                self.log.info("[SentinelSpawner] Event monitoring cancelled.")
                return

            except Exception as e:
                self.log.warning(
                    f"[SentinelSpawner] Unexpected error while monitoring events: {e}"
                )
                return

        self.log.info(
            f"[SentinelSpawner] Event monitoring finished after {timeout} seconds. No unrecoverable errors detected."
        )

    async def _detect_unrecoverable_error(
        self, reason: str, message: str
    ) -> Optional[HubHTTPError]:
        """
        Classifies errors based on Kubernetes event reason and message. Returns an instance
        of `HubHTTPError` for unrecoverable errors, otherwise None. The error is created to be raised
        in the `start()` method, finishing the spawn process and informing the user about the issue
        in the JupyterHub interface.

        Args:
            reason (str): The reason field from the Kubernetes event.
            message (str): The message field from the Kubernetes event.

        Returns:
            error (Optional[HubHTTPError]): The classified HTTP error or None if not unrecoverable.
        """
        if "Failed" in reason and (
            "ErrImagePull" in message
            or "ImagePullBackOff" in message
            or "InvalidImageName" in message
        ):
            return HubHTTPError(
                404,
                f"Notebook failed to start: Unable to pull the notebook image. Reason: {reason}, Message: {message}",
                f"Failed to pull the notebook image. Check the image name and registry credentials.<br>{GENERAL_INFO}",
            )

        if "FailedScheduling" in reason and (
            "persistentvolumeclaim" in message and "not found" in message
        ):
            return HubHTTPError(
                404,
                f"Notebook failed to start: PersistentVolumeClaim (PVC) not found. Reason: {reason}, Message: {message}",
                f"Notebook failed to start because the specified PersistentVolumeClaim (PVC) was not found.<br>{GENERAL_INFO}",
            )

        if "FailedScheduling" in reason and (
            "Insufficient cpu" in message
            or "Insufficient memory" in message
            or "Insufficient nvidia.com/gpu" in message  # full GPU
            or "Insufficient nvidia.com/mig" in message  # MIG
        ):
            return await self._handle_insufficient_resources(reason, message)

        return None

    async def _handle_insufficient_resources(
        self, reason: str, message: str
    ) -> HubHTTPError:
        """
        Handles insufficient resource errors by querying Prometheus and
        prompting an AI model for explanation and suggestions.
        On successful Prometheus and AI calls, returns a detailed HubHTTPError.
        On failure, falls back to a generic error message.

        Args:
            reason (str): The reason field from the Kubernetes event.
            message (str): The message field from the Kubernetes event.

        Returns:
            error (HubHTTPError): The classified HTTP error with detailed or generic message.
        """
        # Gather Prometheus data
        try:
            self.log.info("[SentinelSpawner] Querying Prometheus for cluster state...")
            cluster_state = await get_cluster_resource_state()
        except Exception as e:
            # Log an Exception raised during Prometheus querying
            self.log.warning(f"[SentinelSpawner] Failed to query Prometheus: {e}")
            # Fall back to generic error message
            return HubHTTPError(
                409,
                f"Notebook scheduling failed due to insufficient resources. Reason: {reason}, Message: {message}",
                f"Failed to schedule the notebook server due to insufficient resources. Try to lower the amount of requested resources.<br>{GENERAL_INFO}",
            )

        # Build user request dictionary
        requested_resources = {
            "cpu_request": self.cpu_limit,
            "memory_request": self.mem_limit,
        }

        if self.extra_resource_limits:
            model, count = next(iter(self.extra_resource_limits.items()))
            requested_resources["gpu_request"] = {"count": count, "model": model}

        # Prompt AI model for analysis
        try:
            self.log.info(
                "[SentinelSpawner] Prompting AI model to analyze resource insufficiency..."
            )
            ai_response = await chat_with_model(
                message, requested_resources, cluster_state
            )
        except Exception as e:
            # Log an Exception raised during AI prompting
            self.log.warning(f"[SentinelSpawner] Failed to get AI response: {e}")
            # Fall back to generic error message
            return HubHTTPError(
                409,
                f"Notebook scheduling failed due to insufficient resources. Reason: {reason}, Message: {message}",
                f"Failed to schedule the notebook server due to insufficient resources. Try to lower the amount of requested resources.<br>{GENERAL_INFO}",
            )

        explanation = ai_response.get("explanation", "No explanation provided.")
        suggestion = ai_response.get("suggestion", "No suggestion provided.")
        return HubHTTPError(
            409,
            f"Notebook scheduling failed due to insufficient resources. Reason: {reason}, Message: {message}",
            (
                f"Notebook failed to schedule due to insufficient resources.<br>"
                f"<strong>Explanation</strong>: {explanation}<br>"
                f"<strong>Suggestion</strong>: {suggestion}<br>"
                f"{GENERAL_INFO}"
            ),
        )

    def _handle_quota_exceedance(self, e: ApiException):
        """
        Parses a Kubernetes ApiException for quota exceedance,
        calculate remaining available quota, and return structured info.

        Args:
            e (ApiException): The ApiException raised due to quota exceedance.
        Returns:
            dict: Structured information about the quota exceedance, including
                resource types and available amounts.
        """
        if not isinstance(e, ApiException):
            return {"error": "Not an ApiException"}

        try:
            body = json.loads(e.body)
        except (TypeError, json.JSONDecodeError):
            return {"error": "Response body not JSON-formatted", "body": e.body}

        message = body.get("message", "")
        if "exceeded quota" not in message:
            return {"error": "No quota information found", "message": message}

        # Extract resource types (memory, cpu)
        resources = re.findall(r"(?:requests|limits)\.(memory|cpu)=", message)
        if not resources:
            return {"error": "Could not detect resource type"}

        result = {"quota_name": None, "resources": {}}

        # Extract quota name
        quota_match = re.search(r"exceeded quota: ([^,]+)", message)
        if quota_match:
            result["quota_name"] = quota_match.group(1)

        self.log.debug(
            f"[SentinelSpawner] Detected quota exceedance for resources: {set(resources)}"
        )

        for resource in set(resources):
            self.log.debug(f"[SentinelSpawner] Checking quota for resource: {resource}")
            pattern = (
                rf"used:[^:]*?requests\.{resource}=([0-9A-Za-z]+)[^:]*?"
                rf"limited:[^:]*?requests\.{resource}=([0-9A-Za-z]+)"
            )

            match = re.search(pattern, message)
            self.log.debug(
                f"[Debug] Regex match for {resource}: {match.groups() if match else 'none'}"
            )
            if not match:
                continue

            used_str, limit_str = match.groups()
            used = self._convert_to_base(resource, used_str)
            limit = self._convert_to_base(resource, limit_str)
            available = max(limit - used, 0)

            result["resources"][resource] = {
                "used": used_str,
                "limit": limit_str,
                "available": self._format_human_readable(resource, available),
            }
            self.log.debug(
                f"[SentinelSpawner] Resource '{resource}': used={used_str}, limit={limit_str}"
            )

        return result

    def _convert_to_base(self, resource: str, value_str: str) -> float:
        """Converts memory (Mi, Gi) to bytes, or CPU (m) to cores."""
        if resource == "memory":
            match = re.match(r"(\d+)([KMG]i)?", value_str)

            if not match:
                return 0

            value, unit = match.groups()
            value = float(value)
            unit_multipliers = {"Ki": 1024, "Mi": 1024**2, "Gi": 1024**3}
            return value * unit_multipliers.get(unit, 1)

        elif resource == "cpu":
            match = re.match(r"(\d+)(m)?", value_str)

            if not match:
                return 0

            value, milli = match.groups()
            value = float(value)
            return value / 1000 if milli else value

        return 0

    def _format_human_readable(self, resource: str, value: float) -> str:
        """Converts bytes or cores back to human-readable units (Gi, cores)."""
        if resource == "memory":
            gib = value / (1024**3)
            return f"{int(gib)} GB"  # Actually GiB, but user is prompted in GB

        elif resource == "cpu":
            return f"{int(value)}"

        return str(value)

    def _format_quota_exceeded_message(self, quota_info: dict) -> str:
        """
        Creates a user-friendly message summarizing available resources
        after a quota-exceeded error.

        Args:
            quota_info (dict): Structured information about the quota exceedance.
        Returns:
            message (str): Formatted HTML message for the user.
        """
        resources_info = []
        for resource, data in quota_info.get("resources", {}).items():
            available = data.get("available")
            if not available:
                continue

            if resource == "memory":
                label = "memory"
            elif resource == "cpu":
                label = "CPU cores"
            else:
                label = resource

            resources_info.append(f"{available} {label}")

        if resources_info:
            suggestion = (
                "You currently have approximately "
                + " and ".join(resources_info)
                + " available under your quota. "
                "Try lowering your requested resources below these values."
            )
        else:
            suggestion = (
                "Try lowering your requested CPU or memory usage and try again."
            )

        return (
            "Notebook failed to start because your resource quota has been exceeded.<br>"
            f"{suggestion}<br>"
            f"{GENERAL_INFO}"
        )

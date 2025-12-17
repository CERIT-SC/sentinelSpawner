import asyncio
import urllib.parse
import json
import aiohttp
from enum import Enum

from .config import PROMADDR

# Prometheus queries
CPU_QUERY = '(sum by (node) (kube_node_status_allocatable{resource="cpu",unit="core"}) - sum by (node) (kube_pod_container_resource_requests{resource="cpu",unit="core"})) unless on(node) kube_node_spec_taint{effect="NoSchedule", key="node.kubernetes.io/unschedulable"}'
MEM_QUERY = '(sum by (node) (kube_node_status_allocatable{resource="memory",unit="byte"}) - sum by (node) (kube_pod_container_resource_requests{resource="memory",unit="byte"})) unless on(node) kube_node_spec_taint{effect="NoSchedule", key="node.kubernetes.io/unschedulable"}'
GPU_QUERY = 'label_replace(DCGM_FI_DEV_FB_FREE, "node", "$1", "Hostname", "(.*)") unless on(node) kube_node_spec_taint{effect="NoSchedule", key="node.kubernetes.io/unschedulable"}'


class Resource(Enum):
    CPU = 0
    MEMORY = 1
    GPU = 2


async def get_cluster_resource_state() -> dict:
    """
    Queries Prometheus for cluster resource state and parses results.
    Executes CPU, memory, and GPU queries and combines results into a single
    dictionary representing free resources per node.

    Returns:
        dict: Cluster state with free CPU, memory, and GPU resources per node
    Raises:
        Exception: On failure raises an exception with context (URLError, HTTPError, etc.)
    """
    if not PROMADDR:
        raise ValueError("Prometheus address is not configured.")

    results = await asyncio.gather(
        query_prometheus(PROMADDR, CPU_QUERY),
        query_prometheus(PROMADDR, MEM_QUERY),
        query_prometheus(PROMADDR, GPU_QUERY),
    )
    return parse_query_results(results)


async def query_prometheus(prometheus_url: str, query: str, timeout: int = 10) -> list:
    """
    Performs a Prometheus instant query and returns the raw 'result' list.

    On success: returns the list from data['data']['result'].\n
    On failure: raises an Exception with context (URLError, HTTPError, etc.).

    Args:
        prometheus_url (str): Prometheus server URL
        query (str): Prometheus query expression
        timeout (int): Request timeout in seconds

    Returns:
        dict: Query results or error information

    Raises:
        urllib.error.URLError: On URL errors
        urllib.error.HTTPError: On HTTP errors
        json.JSONDecodeError: On JSON parsing errors
        Exception: On other unexpected errors
    """
    try:
        encoded_query = urllib.parse.quote(query)
        query_url = f"{prometheus_url}/api/v1/query?query={encoded_query}"

        timeout_obj = aiohttp.ClientTimeout(total=timeout)
        async with aiohttp.ClientSession(timeout=timeout_obj) as session:
            async with session.get(
                query_url, headers={"User-Agent": "Python-Prometheus-Client"}
            ) as resp:
                resp.raise_for_status()
                body = await resp.text()

        data = json.loads(body)

        if data.get("status") != "success":
            raise RuntimeError(
                f"Prometheus query failed: {data.get('error', 'unknown error')}"
            )

        return data.get("data", {}).get("result", [])

    except aiohttp.ClientError as e:
        raise RuntimeError(f"HTTP error during Prometheus query: {e}") from e
    except json.JSONDecodeError as e:
        raise RuntimeError(f"JSON decode error during Prometheus query: {e}") from e
    except Exception as e:
        raise RuntimeError(f"Unexpected error during Prometheus query: {e}") from e


def parse_query_results(results: tuple) -> dict:
    """
    Parses CPU, memory, and GPU query results into cluster state.

    Args:
        results (list): List of Prometheus query result dictionaries

    Returns:
        dict: Cluster state dictionary
    """
    cluster_state = {}
    cpu_query_result = results[Resource.CPU.value]
    mem_query_result = results[Resource.MEMORY.value]
    gpu_query_result = results[Resource.GPU.value]

    parse_cluster_resource(cpu_query_result, cluster_state, "cpu_free", float)
    parse_cluster_resource(mem_query_result, cluster_state, "memory_free", int)
    parse_cluster_gpu_resource(gpu_query_result, cluster_state)

    return cluster_state


def parse_cluster_resource(
    query_result: list,
    cluster_state: dict,
    resource: str,
    cast: callable = float,
) -> None:
    """
    Parses Prometheus query results for CPU or memory and updates cluster state.

    Args:
        query_result (list): Raw Prometheus results
        cluster_state (dict): Current cluster state being built
        resource (str): Resource key ("cpu_free" or "memory_free")
        cast (callable[float | int]): Type conversion function (default: float)
    """
    for item in query_result:
        metric = item.get("metric", {})
        node = (
            metric.get("node") or metric.get("instance", "").split(":")[0] or "unknown"
        )
        try:
            value_field = item.get("value")
            value = (
                cast(value_field[1]) if value_field and len(value_field) >= 2 else None
            )
        except Exception:
            value = None

        entry = cluster_state.setdefault(
            node, {"cpu_free": None, "memory_free": None, "gpu_free": []}
        )
        entry[resource] = value


def parse_cluster_gpu_resource(gpu_query_result: list, cluster_state: dict) -> None:
    """
    Parses GPU query results and updates cluster state.

    Handles deduplication of GPUs by UUID and partition ID (MIG).
    Includes partition profile in model name if available.

    Args:
        gpu_query_result (list): Raw GPU query results from Prometheus
        cluster_state (dict): Current cluster state being built
    """
    seen_gpus = set()  # filter out duplicates by (UUID, GPU_I_ID)
    for item in gpu_query_result:
        metric = item.get("metric", {})
        node = (
            metric.get("Hostname")
            or metric.get("instance", "").split(":")[0]
            or "unknown"
        )

        uuid = metric.get("UUID")
        gpu_id = metric.get("GPU_I_ID")  # MIG partition ID if present
        dedup_key = (uuid, gpu_id)

        if dedup_key in seen_gpus:
            continue

        seen_gpus.add(dedup_key)

        try:
            fb_free = float(
                item["value"][1]
            )  # free framebuffer memory (MiB or bytes depending on exporter)
        except Exception:
            fb_free = None

        model = metric.get("modelName", "Unknown GPU")
        if "GPU_I_PROFILE" in metric:  # e.g. 1g.10gb
            model = f"{model} (MIG {metric['GPU_I_PROFILE']})"

        gpu_info = {
            "model": model,
            "free_memory": fb_free,
        }

        entry = cluster_state.setdefault(
            node, {"cpu_free": None, "memory_free": None, "gpu_free": []}
        )
        entry["gpu_free"].append(gpu_info)

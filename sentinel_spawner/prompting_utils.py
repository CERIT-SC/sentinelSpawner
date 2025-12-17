import asyncio
import json
from typing import Optional
import aiohttp

from .config import AI_MODEL_ENDPOINT

# Configuration for AI model interaction
MAX_RETRIES = 2
RETRY_DELAY = 3  # seconds
SYSTEM_PROMPT = """
You are an assistant that helps JupyterHub users troubleshoot notebook spawn errors.
When answering, always follow the following rules.

Rules:
- Be concise and clear.
- Always check if the requested resources can fit on any single node in the cluster.
- Compare `user_request` to each node in `cluster_resources`. 
- If at least one node satisfies the request, explain this and suggest retrying, because the error may have been transient or unrelated to resources.
- If no node satisfies the request, suggest specific resource adjustments the user can try (e.g., lower CPU, reduce memory, change GPU model/count).
- If the issue cannot be resolved by the user (e.g., GPU type not available at all), advise contacting administrators.
- If one resource does not fit the request, suggest changing that resource only. (e.g., if CPU is too high but memory and GPU fit, suggest lowering CPU only).
- Provide a concrete request suggestion the user can try, make sure the request can fit on at least one node and try to minimize the changes from the original request.
(e.g. if the user requested 16 CPU, 64Gi memory, and 2 A100 GPUs, and no node can satisfy this, but some nodes can provide 12 CPU, 64Gi memory, and 2 A100 GPUs, suggest that).
- Convert memory units from bytes to GB for user-friendly suggestions (1 GiB = 1024^3 bytes).
- Do NOT mention any internal cluster information - this includes node names, their resource counts, or the total cluster resources.
- Do NOT give user any information that you have gathered from the `cluster_resources` part of the input data. No maximum or minimum resource count on any single node.

Input format: always a single JSON object with:
- `error_message`: the error from JupyterHub.
- `user_request`: the requested CPU, memory, and GPU.
- `cluster_resources`: free resources per node.

Output format: strictly a JSON object:
{
  "explanation": "...", # short reason why the spawn failed
  "suggestion": "..." # concrete alternative request the user could try
}
"""


async def chat_with_model(
    error_message: str, user_request: dict, cluster_resources: dict
) -> Optional[dict]:
    """Safely queries the AI endpoint with a retry mechanism.
    Args:
        error_message (str): The error message encountered during spawn.
        user_request (dict): The user's requested resources.
        cluster_resources (dict): The current free resources in the cluster.
    Returns:
        Optional[dict]: Parsed model response with 'explanation' and 'suggestion', or
                        None if the response is invalid.
    Raises:
        HTTPError: If the request fails after retries.
        Exception: For other unexpected errors.
    """
    if not AI_MODEL_ENDPOINT:
        raise ValueError("AI model endpoint is not configured.")

    input_data = {
        "error_message": error_message,
        "user_request": user_request,
        "cluster_resources": cluster_resources,
    }

    payload = {
        "model": "qwen3-coder",
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": json.dumps(input_data, indent=2)},
        ],
    }

    headers = {"Content-Type": "application/json"}

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            timeout_obj = aiohttp.ClientTimeout(total=10)
            async with aiohttp.ClientSession(timeout=timeout_obj) as session:
                async with session.post(
                    AI_MODEL_ENDPOINT, headers=headers, json=payload
                ) as resp:
                    resp.raise_for_status()
                    body = await resp.text()

            data = json.loads(body)
            content = data["choices"][0]["message"]["content"]

            if not content:
                raise ValueError("No content in model response")

            parsed = json.loads(content)
            if (
                isinstance(parsed, dict)
                and "explanation" in parsed
                and "suggestion" in parsed
            ):
                return parsed

            return None

        except aiohttp.ClientError as e:
            if attempt < MAX_RETRIES:
                await asyncio.sleep(RETRY_DELAY)
                continue
            raise RuntimeError(f"HTTP error during AI request: {e}") from e
        except Exception as e:
            raise e

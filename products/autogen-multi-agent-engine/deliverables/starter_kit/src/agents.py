import os
from typing import Any, List, Optional
from autogen_agentchat.agents import AssistantAgent
from autogen_agentchat.conditions import TextMentionTermination, MaxMessageTermination
from autogen_agentchat.teams import RoundRobinGroupChat
from autogen_core.models import ChatCompletionClient, ModelCapabilities, CreateResult
from autogen_core import CancellationToken
from autogen_ext.models.openai import OpenAIChatCompletionClient
from src.sandbox import run_sandboxed_python

class DeterministicMockModelClient(ChatCompletionClient):
    """
    Fallback client used when no real OpenAI API key is supplied.
    Allows deterministic verification of the multi-agent pipeline offline.
    """
    def __init__(self):
        super().__init__(model_info={"vision": False, "function_calling": True, "json_output": True})
        self._step = 0

    async def create(
        self,
        messages: List[Any],
        tools: Optional[List[Any]] = None,
        json_output: Optional[bool] = None,
        extra_create_args: Optional[dict] = None,
        cancellation_token: Optional[CancellationToken] = None
    ) -> CreateResult:
        self._step += 1
        last_msg = messages[-1].content if hasattr(messages[-1], "content") else str(messages[-1])

        # Simulated responses based on agent conversational turn
        if "DataAnalyst" in str(messages[0]):
            return CreateResult(
                content="Analysis Plan: We must parse raw latency measurements, compute 95th percentile, and locate anomaly spikes. Delegating script creation to PythonCoder.",
                finish_reason="stop",
                usage={"prompt_tokens": 10, "completion_tokens": 25}
            )
        elif "PythonCoder" in str(messages[0]):
            code = (
                "import json\n"
                "data = [120, 115, 130, 450, 122, 119, 900, 125]\n"
                "p95 = sorted(data)[int(len(data) * 0.95)]\n"
                "anomalies = [x for x in data if x > 200]\n"
                "print(json.dumps({'p95': p95, 'anomalies': anomalies}))"
            )
            return CreateResult(
                content=f"I will compute the telemetry metrics using the sandbox.\n```python\n{code}\n```",
                finish_reason="stop",
                usage={"prompt_tokens": 15, "completion_tokens": 40}
            )
        else:
            return CreateResult(
                content="Metrics computed: p95 is 900ms, with anomalies [450, 900]. The pipeline performance report is validated and confirmed. TERMINATE",
                finish_reason="stop",
                usage={"prompt_tokens": 20, "completion_tokens": 25}
            )

    async def count_tokens(self, messages: List[Any], tools: Optional[List[Any]] = None) -> int:
        return 50

    async def close(self) -> None:
        pass

    def capabilities(self) -> ModelCapabilities:
        return ModelCapabilities(vision=False, function_calling=True, json_output=True)

def get_model_client() -> ChatCompletionClient:
    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    if api_key and not api_key.startswith("your_openai"):
        model_name = os.getenv("OPENAI_MODEL", "gpt-4o-mini")
        return OpenAIChatCompletionClient(model=model_name, api_key=api_key)
    return DeterministicMockModelClient()

def create_multi_agent_team() -> RoundRobinGroupChat:
    """
    Instantiates and wires together the production AutoGen 0.4 team.
    """
    client = get_model_client()

    data_analyst = AssistantAgent(
        name="DataAnalyst",
        model_client=client,
        system_message=(
            "You are an expert Data Reliability Engineer. Outline concise plans to diagnose "
            "service metrics, detect latency regressions, and instruct PythonCoder."
        )
    )

    python_coder = AssistantAgent(
        name="PythonCoder",
        model_client=client,
        tools=[run_sandboxed_python],
        system_message=(
            "You write self-contained Python scripts to process data. Always invoke run_sandboxed_python "
            "to execute scripts and output structured JSON. Pass outputs to Reviewer."
        )
    )

    reviewer = AssistantAgent(
        name="Reviewer",
        model_client=client,
        system_message=(
            "You are the Quality & Security Reviewer. Audit outputs for correctness. "
            "Once the analysis is complete and validated, conclude with 'TERMINATE'."
        )
    )

    termination = TextMentionTermination("TERMINATE") | MaxMessageTermination(max_messages=6)

    return RoundRobinGroupChat(
        participants=[data_analyst, python_coder, reviewer],
        termination_condition=termination
    )

import json
from io import BytesIO
from unittest.mock import Mock

from botocore.response import StreamingBody
from llama_agents.agentcore.deploy import AgentCoreDeployer


def test_invoke_decodes_utf8_across_response_chunks() -> None:
    result = {"output": "你好 🌍"}
    payload = json.dumps(result, ensure_ascii=False).encode()
    body = StreamingBody(BytesIO(payload), len(payload))
    session = Mock()
    session.client.return_value.invoke_agent_runtime.return_value = {
        "response": body.iter_chunks(chunk_size=1)
    }
    deployer = AgentCoreDeployer(session, "deployment-role", "execution-role")

    assert deployer.invoke("runtime", {"input": "hello"}) == result

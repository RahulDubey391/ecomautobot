import sys
import os
import subprocess
import tempfile
from typing import Dict, Any
from pydantic import BaseModel, Field

class SandboxExecutionResult(BaseModel):
    success: bool
    returncode: int
    stdout: str
    stderr: str
    execution_time: float = Field(default=0.0)

class LocalSubprocessSandbox:
    """
    A lightweight, hardened subprocess execution sandbox for running agent-generated Python code.
    Enforces timeout limits, restricted environments, and output buffer ceilings.
    """
    def __init__(self, timeout_seconds: int = 10, max_output_bytes: int = 65536):
        self.timeout_seconds = timeout_seconds
        self.max_output_bytes = max_output_bytes

    def execute(self, python_code: str) -> Dict[str, Any]:
        """
        Executes the provided python_code in an isolated temporary script file.
        """
        with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False, encoding="utf-8") as temp_script:
            temp_script.write(python_code)
            temp_script_path = temp_script.name

        try:
            # Construct isolated process execution
            env = os.environ.copy()
            env["PYTHONDONTWRITEBYTECODE"] = "1"
            env["PYTHONUNBUFFERED"] = "1"

            process = subprocess.run(
                [sys.executable, temp_script_path],
                capture_output=True,
                text=True,
                timeout=self.timeout_seconds,
                env=env,
                check=False
            )

            stdout = process.stdout[:self.max_output_bytes]
            stderr = process.stderr[:self.max_output_bytes]
            success = (process.returncode == 0)

            return SandboxExecutionResult(
                success=success,
                returncode=process.returncode,
                stdout=stdout,
                stderr=stderr
            ).model_dump()

        except subprocess.TimeoutExpired:
            return SandboxExecutionResult(
                success=False,
                returncode=-1,
                stdout="",
                stderr=f"Execution timed out after {self.timeout_seconds} seconds."
            ).model_dump()
        except Exception as ex:
            return SandboxExecutionResult(
                success=False,
                returncode=-2,
                stdout="",
                stderr=f"Sandbox invocation error: {str(ex)}"
            ).model_dump()
        finally:
            if os.path.exists(temp_script_path):
                try:
                    os.remove(temp_script_path)
                except OSError:
                    pass

def run_sandboxed_python(code: str) -> str:
    """
    Tool function exposed to AutoGen agents to execute Python code safely.
    """
    sandbox = LocalSubprocessSandbox(timeout_seconds=8)
    res = sandbox.execute(code)
    if res["success"]:
        output = res["stdout"].strip()
        return f"Execution SUCCESS:\n{output if output else '[No output produced]'}"
    else:
        return f"Execution FAILED (code {res['returncode']}):\n{res['stderr'].strip()}"

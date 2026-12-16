import time
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import ray
from ray import serve

fastapi_app = FastAPI(title="Production Ray Distributed AI Gateway", version="1.0.0")


class PredictionRequest(BaseModel):
    text: str
    max_tokens: int = 64


class PredictionResponse(BaseModel):
    input_length: int
    generated_text: str
    model_version: str
    inference_time_ms: float


@serve.deployment(
    num_replicas=2,
    max_ongoing_requests=50,
    ray_actor_options={"num_cpus": 0.5}
)
class TextClassifierModel:
    def __init__(self):
        self.model_version = "v2.1-distilbert-fast"
        self.call_count = 0

    def predict(self, text: str) -> dict:
        self.call_count += 1
        time.sleep(0.015)  # Simulate forward pass
        tokens = text.split()
        return {
            "model_version": self.model_version,
            "summary": f"Summary [{len(tokens)} tokens]: {text[:48]}...",
            "call_count": self.call_count
        }


@serve.deployment(
    autoscaling_config={
        "min_replicas": 1,
        "initial_replicas": 1,
        "max_replicas": 4,
        "target_ongoing_requests": 10,
    },
    ray_actor_options={"num_cpus": 0.5}
)
@serve.ingress(fastapi_app)
class IngressGateway:
    def __init__(self, model_handle):
        self.model_handle = model_handle

    @fastapi_app.get("/healthz")
    def health_check(self) -> dict[str, str]:
        return {"status": "healthy", "timestamp": str(time.time())}

    @fastapi_app.post("/predict", response_model=PredictionResponse)
    async def handle_predict(self, request: PredictionRequest) -> PredictionResponse:
        if not request.text.strip():
            raise HTTPException(status_code=400, detail="text cannot be empty")

        start_time = time.perf_counter()
        # Non-blocking async invocation of internal model replica
        result = await self.model_handle.predict.remote(request.text)
        elapsed_ms = (time.perf_counter() - start_time) * 1000.0

        return PredictionResponse(
            input_length=len(request.text),
            generated_text=result["summary"],
            model_version=result["model_version"],
            inference_time_ms=round(elapsed_ms, 2)
        )


# Build the composed deployment graph
def entrypoint() -> serve.Application:
    classifier = TextClassifierModel.bind()
    return IngressGateway.bind(classifier)


if __name__ == "__main__":
    # Standalone verification runner
    ray.init(ignore_reinit_error=True)
    app = entrypoint()
    handle = serve.run(app, route_prefix="/")
    print("[Serve Local] Serve application started on http://127.0.0.1:8000")

# app.py
import asyncio
import json
from typing import Optional
import base64

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import PlainTextResponse
import websockets
from websockets.legacy.protocol import WebSocketCommonProtocol
from websockets.exceptions import ConnectionClosed

# ===== 与原脚本保持一致的上游地址 =====
HOST = "us-central1-aiplatform.googleapis.com"
SERVICE_URL = f"wss://{HOST}/ws/google.cloud.aiplatform.v1beta1.LlmBidiService/BidiGenerateContent"

DEBUG = False

app = FastAPI(title="WS bidi proxy (FastAPI same behavior)")

@app.get("/healthz", response_class=PlainTextResponse)
async def healthz():
    return "ok"

async def proxy_task(src, dst: WebSocketCommonProtocol, label: str) -> None:
    """
    与旧后端一致：把每条消息当 JSON 文本解析后再发（json.loads -> json.dumps）
    """
    try:
        while True:
            # FastAPI WebSocket 接收
            msg = await src.receive()
            if msg["type"] == "websocket.disconnect":
                break
            data = msg.get("text")
            if data is None:
                # 若不是文本，这里简单忽略（与旧端接收 JSON 文本的假设保持一致）
                continue

            try:
                obj = json.loads(data)
                if DEBUG:
                    print(f"[{label}] proxying:", obj)
                await dst.send(json.dumps(obj))
            except Exception as e:
                print(f"[{label}] Error processing message: {e}")
                # 出错也继续读下一条
                continue
    finally:
        try:
            await dst.close()
        except Exception:
            pass

async def proxy_task_upstream(src, dst, label: str) -> None:
    """
    从上游收消息 → 一律以“文本”发给浏览器。
    - 若是 str：直接 send_text
    - 若是 bytes：优先尝试 utf-8 解码；如果失败，则 base64 并包一层 JSON
      这样前端依旧可以 JSON.parse，不会出现 Blob 导致的语法错误。
    """
    try:
        while True:
            try:
                msg = await src.recv()  # 可能是 str 或 bytes
            except ConnectionClosed:
                break

            if isinstance(msg, (bytes, bytearray)):
                try:
                    # 尝试按 UTF-8 直接当文本（很多服务的“文本帧”本质也是 bytes）
                    text = msg.decode("utf-8")
                    await dst.send_text(text)
                except UnicodeDecodeError:
                    # 确认是非文本的二进制（例如音频），封成 JSON 字符串发给前端
                    payload = {
                        "type": "binary",
                        "encoding": "base64",
                        "data": base64.b64encode(msg).decode("ascii"),
                    }
                    await dst.send_text(json.dumps(payload))
            else:
                # 已经是 str，原样转发
                await dst.send_text(msg)
    except Exception as e:
        # 可加日志；为简洁省略
        pass
    finally:
        try:
            await dst.close()
        except Exception:
            pass

async def create_proxy(client_ws: WebSocket, bearer_token: str) -> None:
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {bearer_token}",
    }
    async with websockets.connect(SERVICE_URL, additional_headers=headers) as upstream_ws:
        # 双向转发（与旧端一致的方向对称）
        c2s = asyncio.create_task(proxy_task(client_ws, upstream_ws, "c→s"))
        s2c = asyncio.create_task(proxy_task_upstream(upstream_ws, client_ws, "s→c"))
        await asyncio.gather(c2s, s2c)

@app.websocket("/")
async def root_ws(websocket: WebSocket):
    # 接受连接
    await websocket.accept()

    # 等待首条消息（和旧端一样：5 秒超时、必须是 JSON 且包含 bearer_token）
    try:
        first = await asyncio.wait_for(websocket.receive_text(), timeout=5.0)
    except asyncio.TimeoutError:
        await websocket.close(code=1008, reason="Bearer token required in first message")
        return
    except WebSocketDisconnect:
        return

    try:
        auth_data = json.loads(first)
    except json.JSONDecodeError:
        await websocket.close(code=1007, reason="First message must be JSON")
        return

    bearer_token: Optional[str] = auth_data.get("bearer_token")
    if not bearer_token:
        await websocket.close(code=1008, reason="Bearer token missing")
        return

    # 与旧端一致：忽略首条消息里的其它字段（例如 service_url），不转发
    # 之后开始代理
    await create_proxy(websocket, bearer_token)

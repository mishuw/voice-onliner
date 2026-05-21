import asyncio
import websockets
import zstandard as zstd
import erlpack
import os
import aiohttp
import base64

from logmagix import Logger
from functools import wraps
from typing import Dict, Any, Optional
from modules.utils import MiscUtils

GATEWAY_URL: str = "wss://gateway.discord.gg/?v=9&encoding=etf&compress=zstd-stream"

TOKEN: str = 'tokenini yaz'

DEBUG = False

log = Logger(
    style=1,
    prefix="voucher"
)

def debug(func_or_message, *args, **kwargs) -> callable:
    if callable(func_or_message):
        @wraps(func_or_message)
        def wrapper(*args, **kwargs):
            result = func_or_message(*args, **kwargs)
            if DEBUG:
                log.debug(f"{func_or_message.__name__} returned: {result}")
            return result
        return wrapper
    else:
        if DEBUG:
            log.debug(f"Debug: {func_or_message}")

class DiscordClient:
    def __init__(self, token: str):
        self.session = aiohttp.ClientSession()
        self.stream_key = None
        self.user_id = None
        self.token: str = token
        self.ws: Optional[websockets.WebSocketServerProtocol] = None
        self.heartbeat_interval: Optional[int] = None
        self.last_heartbeat_ack: bool = True
        self.sequence: Optional[int] = None
        self.heartbeat_task: Optional[asyncio.Task] = None
        self.message_count: int = 0
        self.preview_sent: bool = False
        
        self.logger = log
        self.utils = MiscUtils()

        os.makedirs("logs", exist_ok=True)

    async def connect(self) -> None:
        try:
            self.ws = await websockets.connect(GATEWAY_URL)
            self.logger.success("Connected to Discord Gateway")
            await self.listen()
        except Exception as e:
            self.logger.error(f"Connection error: {e}")
        finally:
            if self.heartbeat_task:
                self.heartbeat_task.cancel()
                try:
                    await self.heartbeat_task
                except asyncio.CancelledError:
                    pass

    async def decompress_message(self, message: bytes) -> Optional[bytes]:
        return self.utils.decompress_message(message)

    async def identify(self) -> None:
        payload: Dict[str, Any] = {
            "op": 2,
            "d": {
                "token": self.token,
                "capabilities": 8193,
                "properties": {
                    "os": "Windows",
                    "browser": "Discord Client",
                    "device": "desktop",
                },
                "presence": {
                    "status": "dnd"
                },
                "compress": True
            }
        }
        await self.send_erlpack(payload)
        
    async def set_preview(self, preview: bytes, preview_type: str = "image/jpeg"):
        if self.stream_key is None:
            self.logger.error("stream_key yok")
            return False

        url = f"https://discord.com/api/v9/streams/{self.stream_key}/preview"

        for attempt in range(5): 
            await asyncio.sleep(1.5 * (attempt + 1)) 

            async with self.session.post(
                url,
                headers={
                    "Authorization": TOKEN,
                },
                json={
                    "thumbnail": f"data:{preview_type};base64,{base64.b64encode(preview).decode('utf-8')}"
                },
            ) as response:

                if response.status == 204:
                    self.logger.success("Preview set OK")
                    return True

                elif response.status == 404:
                    self.logger.warning(f"Preview 404, retrying... ({attempt+1})")
                    continue

                else:
                    text = await response.text()
                    self.logger.error(f"Preview error {response.status}")
                    return False

        return False

    async def send_heartbeat(self) -> None:
        while True:
            try:
                if self.heartbeat_interval:
                    if not self.last_heartbeat_ack:
                        self.logger.error("No ACK, disconnecting")
                        await self.ws.close()
                        return
                    heartbeat: Dict[str, Any] = {
                        "op": 1,
                        "d": self.sequence
                    }
                    await self.send_erlpack(heartbeat)
                    self.last_heartbeat_ack = False
                    self.logger.info("Heartbeat sent")
                    await asyncio.sleep(self.heartbeat_interval / 1000)
                else:
                    await asyncio.sleep(1)
            except asyncio.CancelledError:
                self.logger.warning("Heartbeat task cancelled")
                break
            except Exception as e:
                self.logger.error(f"Heartbeat error: {e}")
                break

    async def send_erlpack(self, data: Dict[str, Any]) -> None:
        packed = erlpack.pack(data)
        await self.ws.send(packed)

    async def handle_message(self, data: Dict[str, Any]) -> None:
        op: Optional[int] = data.get("op")
        t: Optional[str] = data.get("t")
        s: Optional[int] = data.get("s")
        d: Optional[Dict[str, Any]] = data.get("d")

        if s is not None:
            self.sequence = s

        if op == 10:
            self.heartbeat_interval = d["heartbeat_interval"]
            self.logger.success("Hello received, starting heartbeat...")
            self.heartbeat_task = asyncio.create_task(self.send_heartbeat())
            await self.identify()

        elif op == 11:
            self.last_heartbeat_ack = True
            self.logger.info("Heartbeat ACK")

        elif t == "READY":
            self.user_id = d["user"]["id"]
            self.logger.success(f"Logged in as {d['user']['username'].decode()}")
            await self.send_erlpack({
                "op": 4,
                "d": {
                    "guild_id": "1491140839148228789",
                    "channel_id": "1491519427458371594",
                    "self_mute": True,
                    "self_deaf": True, 
                    "self_stream": True
                }
           })
            if not self.preview_sent:
                self.preview_sent = True
                self.stream_key = f"guild:{d['guild_id']}:{d['channel_id']}:{self.user_id}"
                with open("preview.png", "rb") as f:
                    preview_bytes = f.read()
                await self.set_preview(preview_bytes)
                
            
    def clean_for_json(self, obj: Any) -> Any:
        return self.utils.clean_for_json(obj)

    async def listen(self) -> None:
        try:
            async for message in self.ws:
                debug(f"Received {len(message)} bytes")
                if isinstance(message, bytes):
                    debug(f"First 20 bytes: {message[:20].hex()}")

                    decompressed = await self.decompress_message(message)
                    if not decompressed:
                        self.logger.warning("No decompressed data from this message")
                        continue
                    try:
                        data = erlpack.unpack(decompressed)
                        # self.logger.info(f"Event: op={data.get('op')}, t={data.get('t')}")

                        await self.handle_message(data)
                    except Exception as e:
                        self.logger.error(f"ETF decode error: {e}")
                        debug(f"Raw data: {decompressed[:100]}...")
                else:
                    self.logger.warning(f"Received non-bytes message: {message}")
        except Exception as e:
            self.logger.error(f"Listen error: {e}")
        finally:
            if self.heartbeat_task:
                self.heartbeat_task.cancel()
                try:
                    await self.heartbeat_task
                except asyncio.CancelledError:
                    pass


async def main() -> None:
    while True:
        client = DiscordClient(TOKEN)
        await client.connect()

if __name__ == "__main__":
    asyncio.run(main())
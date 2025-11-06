import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO

import requests
from pydub import AudioSegment
from botcall.streaming.models.message import BaseMessage
from botcall.streaming.models.synthesizer import NeetsSynthesizerConfig
from botcall.streaming.synthesizer.base_synthesizer import BaseSynthesizer, SynthesisResult


class NeetsSynthesizer(BaseSynthesizer):
    def __init__(
        self,
        synthesizer_config: NeetsSynthesizerConfig,
    ):
        super().__init__(synthesizer_config)

        self.thread_pool_executor = ThreadPoolExecutor(max_workers=1)

    async def create_speech(
        self,
        message: BaseMessage,
        chunk_size: int,
        is_first_text_chunk: bool = False,
        is_sole_text_chunk: bool = False,
    ) -> SynthesisResult:
        audio_file = BytesIO()

        def thread():
            url = "https://api.neets.ai/v1/tts"

            payload = {
                "params": {"model": "vits"},
                "text": message.text,
                "voice_id": self.synthesizer_config.voice_id,
                "fmt": "wav",
            }

            headers = {
                "accept": "audio/wav",
                "content-type": "application/json",
                "X-API-Key": os.getenv("NEETS"),
            }

            # print("\n\n")

            # print(url)
            # print(payload)
            # print(headers)
            # print("\n\n")

            res = requests.post(url, json=payload, headers=headers)

            audio_file.write(res.content)

        await asyncio.get_event_loop().run_in_executor(self.thread_pool_executor, thread)
        audio_file.seek(0)
        # TODO: probably needs to be in a thread
        audio_segment: AudioSegment = AudioSegment.from_wav(audio_file)  # type: ignore
        output_bytes_io = BytesIO()
        audio_segment.export(output_bytes_io, format="wav")  # type: ignore

        result = self.create_synthesis_result_from_wav(
            synthesizer_config=self.synthesizer_config,
            file=output_bytes_io,
            message=message,
            chunk_size=chunk_size,
        )
        return result


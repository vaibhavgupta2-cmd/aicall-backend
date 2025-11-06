import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO

import requests
from pydub import AudioSegment
from botcall.streaming.models.message import BaseMessage
from botcall.streaming.models.synthesizer import SmallestSynthesizerConfig
from botcall.streaming.synthesizer.base_synthesizer import BaseSynthesizer, SynthesisResult


class SmallestSynthesizer(BaseSynthesizer):

    def __init__(
        self,
        synthesizer_config: SmallestSynthesizerConfig,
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
        model = "lightning" if self.synthesizer_config.model_id == "V1" else "lightning"  # Default to lightning-v2 when model_id is None

        def thread():
            url = f"https://waves-api.smallest.ai/api/v1/{model}/get_speech"

            payload = {
                "text": message.text,
                "sample_rate": 16000,
                "voice_id": self.synthesizer_config.voice_id,
                "speed": 1,
                "add_wav_header": True,
                "language":"hi"
            }

            headers = {
                "accept": "audio/wav",
                "content-type": "application/json",
                "Authorization": f"Bearer {self.synthesizer_config.api_key}",
            }

            res = requests.post(url, json=payload, headers=headers)
            # print(res.content)
            res.raise_for_status()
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


from botcall.streaming.models.transcriber import (
    AssemblyAITranscriberConfig,
    AzureTranscriberConfig,
    DeepgramTranscriberConfig,
    GladiaTranscriberConfig,
    GoogleTranscriberConfig,
    RevAITranscriberConfig,
    TranscriberConfig,
)
from botcall.streaming.transcriber.abstract_factory import AbstractTranscriberFactory
from botcall.streaming.transcriber.assembly_ai_transcriber import AssemblyAITranscriber
from botcall.streaming.transcriber.azure_transcriber import AzureTranscriber
from botcall.streaming.transcriber.deepgram_transcriber import DeepgramTranscriber
from botcall.streaming.transcriber.gladia_transcriber import GladiaTranscriber
from botcall.streaming.transcriber.google_transcriber import GoogleTranscriber
from botcall.streaming.transcriber.rev_ai_transcriber import RevAITranscriber


class DefaultTranscriberFactory(AbstractTranscriberFactory):
    def create_transcriber(
        self,
        transcriber_config: TranscriberConfig,
    ):
        if isinstance(transcriber_config, DeepgramTranscriberConfig):
            return DeepgramTranscriber(transcriber_config)
        elif isinstance(transcriber_config, GoogleTranscriberConfig):
            return GoogleTranscriber(transcriber_config)
        elif isinstance(transcriber_config, AssemblyAITranscriberConfig):
            return AssemblyAITranscriber(transcriber_config)
        elif isinstance(transcriber_config, RevAITranscriberConfig):
            return RevAITranscriber(transcriber_config)
        elif isinstance(transcriber_config, AzureTranscriberConfig):
            return AzureTranscriber(transcriber_config)
        elif isinstance(transcriber_config, GladiaTranscriberConfig):
            return GladiaTranscriber(transcriber_config)
        else:
            raise Exception("Invalid transcriber config")


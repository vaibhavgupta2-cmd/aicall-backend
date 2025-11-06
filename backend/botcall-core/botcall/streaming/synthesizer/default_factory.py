from typing import Type

from botcall.streaming.models.synthesizer import (
    AzureSynthesizerConfig,
    CartesiaSynthesizerConfig,
    ElevenLabsSynthesizerConfig,
    GTTSSynthesizerConfig,
    NeetsSynthesizerConfig,
    PlayHtSynthesizerConfig,
    RimeSynthesizerConfig,
    SmallestSynthesizerConfig,
    StreamElementsSynthesizerConfig,
    SynthesizerConfig,
)
from botcall.streaming.synthesizer.abstract_factory import AbstractSynthesizerFactory
from botcall.streaming.synthesizer.azure_synthesizer import AzureSynthesizer
from botcall.streaming.synthesizer.base_synthesizer import BaseSynthesizer
from botcall.streaming.synthesizer.cartesia_synthesizer import CartesiaSynthesizer
from botcall.streaming.synthesizer.eleven_labs_synthesizer import ElevenLabsSynthesizer
from botcall.streaming.synthesizer.eleven_labs_websocket_synthesizer import ElevenLabsWSSynthesizer
from botcall.streaming.synthesizer.gtts_synthesizer import GTTSSynthesizer
from botcall.streaming.synthesizer.neets_synthesizer import NeetsSynthesizer
from botcall.streaming.synthesizer.play_ht_synthesizer import PlayHtSynthesizer
from botcall.streaming.synthesizer.play_ht_synthesizer_v2 import PlayHtSynthesizerV2
from botcall.streaming.synthesizer.rime_synthesizer import RimeSynthesizer
from botcall.streaming.synthesizer.smallest_synthesizer import SmallestSynthesizer
from botcall.streaming.synthesizer.stream_elements_synthesizer import StreamElementsSynthesizer


class DefaultSynthesizerFactory(AbstractSynthesizerFactory):
    def create_synthesizer(
        self,
        synthesizer_config: SynthesizerConfig,
    ):
        if isinstance(synthesizer_config, AzureSynthesizerConfig):
            return AzureSynthesizer(synthesizer_config)
        elif isinstance(synthesizer_config, CartesiaSynthesizerConfig):
            return CartesiaSynthesizer(synthesizer_config)
        elif isinstance(synthesizer_config, ElevenLabsSynthesizerConfig):
            eleven_labs_synthesizer_class_type: Type[BaseSynthesizer] = ElevenLabsSynthesizer
            if synthesizer_config.experimental_websocket:
                eleven_labs_synthesizer_class_type = ElevenLabsWSSynthesizer
            return eleven_labs_synthesizer_class_type(synthesizer_config)
        elif isinstance(synthesizer_config, PlayHtSynthesizerConfig):
            if synthesizer_config.version == "2":
                return PlayHtSynthesizerV2(synthesizer_config)
            else:
                return PlayHtSynthesizer(synthesizer_config)
        elif isinstance(synthesizer_config, RimeSynthesizerConfig):
            return RimeSynthesizer(synthesizer_config)
        elif isinstance(synthesizer_config, StreamElementsSynthesizerConfig):
            return StreamElementsSynthesizer(synthesizer_config)
        elif isinstance(synthesizer_config, GTTSSynthesizerConfig):
            return GTTSSynthesizer(synthesizer_config=synthesizer_config)
        elif isinstance(synthesizer_config, NeetsSynthesizerConfig):
            return NeetsSynthesizer(synthesizer_config=synthesizer_config)
        elif isinstance(synthesizer_config, SmallestSynthesizerConfig):
            return SmallestSynthesizer(synthesizer_config=synthesizer_config)
        else:
            raise Exception("Invalid synthesizer config")


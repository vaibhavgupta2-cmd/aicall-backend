from typing import Dict, Sequence, Type

from botcall.streaming.action.abstract_factory import AbstractActionFactory
from botcall.streaming.action.base_action import BaseAction
from botcall.streaming.action.dtmf import TwilioDTMF, VonageDTMF
from botcall.streaming.action.end_conversation import EndConversation
from botcall.streaming.action.execute_external_action import ExecuteExternalAction
from botcall.streaming.action.phone_call_action import (
    TwilioPhoneConversationAction,
    VonagePhoneConversationAction,
    PlivoPhoneConversationAction,
    ExotelPhoneConversationAction
)
from botcall.streaming.action.record_email import RecordEmail
from botcall.streaming.action.transfer_call import TwilioTransferCall, VonageTransferCall,PlivoTransferCall, ExotelTransferCall
from botcall.streaming.action.wait import Wait
from botcall.streaming.models.actions import ActionConfig, ActionType

CONVERSATION_ACTIONS: Dict[ActionType, Type[BaseAction]] = {
    ActionType.END_CONVERSATION: EndConversation,
    ActionType.RECORD_EMAIL: RecordEmail,
    ActionType.WAIT: Wait,
    ActionType.EXECUTE_EXTERNAL_ACTION: ExecuteExternalAction,
}

VONAGE_ACTIONS: Dict[ActionType, Type[VonagePhoneConversationAction]] = {
    ActionType.TRANSFER_CALL: VonageTransferCall,
    ActionType.DTMF: VonageDTMF,
}

TWILIO_ACTIONS: Dict[ActionType, Type[TwilioPhoneConversationAction]] = {
    ActionType.TRANSFER_CALL: TwilioTransferCall,
    ActionType.DTMF: TwilioDTMF,
}

PLIVO_ACTIONS: Dict[ActionType, Type[PlivoPhoneConversationAction]] = {
    ActionType.TRANSFER_CALL: PlivoTransferCall,
}

EXOTEL_ACTIONS: Dict[ActionType, Type[ExotelPhoneConversationAction]] = {
    ActionType.TRANSFER_CALL: ExotelTransferCall,
}
class DefaultActionFactory(AbstractActionFactory):
    def __init__(self, actions: Sequence[ActionConfig] | dict = {}, provider: str = "exotel"):

        self.action_configs_dict = {action.type: action for action in actions}
        self.actions = CONVERSATION_ACTIONS
        if provider == "twilio":
            self.actions.update(TWILIO_ACTIONS)
        elif provider == "vonage":
            self.actions.update(VONAGE_ACTIONS)
        elif provider == "plivo":
            self.actions.update(PLIVO_ACTIONS)
        elif provider == "exotel":
            self.actions.update(EXOTEL_ACTIONS)
        elif provider == "websocket":
            pass
        else:
            raise ValueError(f"Unsupported telephony provider: {provider}")

    def create_action(self, action_config: ActionConfig):
        if action_config.type not in self.action_configs_dict:
            raise Exception("Action type not supported by Agent config.")

        action_class = self.actions[action_config.type]

        return action_class(action_config)


from typing import Literal, Type, Optional, Union, get_args, Dict,Any
from datetime import datetime
from dataclasses import dataclass, field
import os
from loguru import logger
from pydantic.v1 import BaseModel, Field
import threading
from botcall.streaming.action.phone_call_action import (
    TwilioPhoneConversationAction,
    VonagePhoneConversationAction,
    PlivoPhoneConversationAction,
    ExotelPhoneConversationAction,
)
from botcall.streaming.models.actions import ActionConfig as botcallActionConfig
from botcall.streaming.models.actions import ActionInput, ActionOutput
from botcall.streaming.utils.async_requester import AsyncRequestor
from botcall.streaming.utils.phone_numbers import sanitize_phone_number
from botcall.streaming.utils.state_manager import (
    TwilioPhoneConversationStateManager,
    VonagePhoneConversationStateManager,
    PlivoPhoneConversationStateManager,
    ExotelPhoneConversationStateManager,
)


class TransferCallEmptyParameters(BaseModel):
    pass


class TransferCallRequiredParameters(BaseModel):
    phone_number: str = Field(..., description="The phone number to transfer the call to")


TransferCallParameters = Union[TransferCallEmptyParameters, TransferCallRequiredParameters]


class TransferCallResponse(BaseModel):
    success: bool


class TransferCallbotcallActionConfig(botcallActionConfig, type="action_transfer_call"):  # type: ignore
    phone_number: Optional[str] = Field(None, description="The phone number to transfer the call to")

    def get_phone_number(self, input: ActionInput) -> str:
        if isinstance(input.params, TransferCallRequiredParameters):
            return input.params.phone_number
        elif isinstance(input.params, TransferCallEmptyParameters):
            assert self.phone_number, "phone number must be set"
            return self.phone_number
        else:
            raise TypeError("Invalid input params type")

    def action_attempt_to_string(self, input: ActionInput) -> str:
        assert isinstance(input.params, get_args(TransferCallParameters))
        return f"Attempting to transfer call to {self.phone_number}"

    def action_result_to_string(self, input: ActionInput, output: ActionOutput) -> str:
        assert isinstance(output.response, TransferCallResponse)
        if output.response.success:
            action_description = "Successfully transferred call"
        else:
            action_description = "Did not transfer call because user interrupted"
        return action_description


FUNCTION_DESCRIPTION = "Transfers the call to a new number. This is never used while on hold."
QUIET = True
IS_INTERRUPTIBLE = True
SHOULD_RESPOND: Literal["always"] = "always"


@dataclass
class TransferInfo:
    phone_number: str
    conversation_state_manager: Any 
    transfer_initiated: bool = True
    call_sid: Optional[str] = None
    timestamp: datetime = field(default_factory=datetime.now)
    call_status: Optional[str] = None
    call_duration: Optional[int] = None
    call_end_time: Optional[str] = None
    recording_url: Optional[str] = None

class ConcurrentTransferTracker:
    def __init__(self):
        self._lock = threading.Lock()
        self._transfers: Dict[str, TransferInfo] = {}  # key: call_sid, value: TransferInfo
    
    def add_transfer(self, phone_number: str, conversation_state_manager,call_sid: str = None) -> str:
        """Add a new transfer. Returns a unique transfer_id"""
        with self._lock:
            transfer_info = TransferInfo(
                phone_number=phone_number, 
                conversation_state_manager=conversation_state_manager,
                call_sid=call_sid,
            )
            if call_sid:
                self._transfers[call_sid] = transfer_info
                return call_sid
            else:
                # Generate temporary ID if call_sid not available yet
                temp_id = f"temp_{datetime.now().timestamp()}"
                self._transfers[temp_id] = transfer_info
                return temp_id
    
    def update_transfer(self, call_sid: str, **kwargs):
        """Update transfer information"""
        with self._lock:
            if call_sid in self._transfers:
                for key, value in kwargs.items():
                    if hasattr(self._transfers[call_sid], key):
                        setattr(self._transfers[call_sid], key, value)
    
    def get_transfer(self, call_sid: str) -> Optional[TransferInfo]:
        """Get transfer info by call_sid"""
        with self._lock:
            return self._transfers.get(call_sid)
    
    def remove_transfer(self, call_sid: str):
        """Remove completed transfer"""
        with self._lock:
            self._transfers.pop(call_sid, None)
    
    def get_all_transfers(self) -> Dict[str, TransferInfo]:
        """Get all active transfers"""
        with self._lock:
            return self._transfers.copy()
        

CONCURRENT_TRANSFER_TRACKER = ConcurrentTransferTracker()


class TwilioTransferCall(
    TwilioPhoneConversationAction[
        TransferCallbotcallActionConfig, TransferCallParameters, TransferCallResponse
    ]
):
    description: str = FUNCTION_DESCRIPTION
    response_type: Type[TransferCallResponse] = TransferCallResponse
    conversation_state_manager: TwilioPhoneConversationStateManager

    @property
    def parameters_type(self) -> Type[TransferCallParameters]:
        if self.action_config.phone_number:
            return TransferCallEmptyParameters
        else:
            return TransferCallRequiredParameters

    def __init__(
        self,
        action_config: TransferCallbotcallActionConfig,
    ):
        super().__init__(
            action_config,
            quiet=QUIET,
            is_interruptible=False,
            should_respond=SHOULD_RESPOND,
        )

    async def transfer_call(self, twilio_call_sid: str, to_phone: str):
        twilio_client = self.conversation_state_manager.create_twilio_client()

        url = "https://api.twilio.com/2010-04-01/Accounts/{twilio_account_sid}/Calls/{twilio_call_sid}.json".format(
            twilio_account_sid=twilio_client.get_telephony_config().account_sid,
            twilio_call_sid=twilio_call_sid,
        )

        twiml_data = "<Response><Dial>{to_phone}</Dial></Response>".format(to_phone=to_phone)

        payload = {"Twiml": twiml_data}

        async with AsyncRequestor().get_session() as session:
            async with session.post(url, data=payload, auth=twilio_client.auth) as response:
                if response.status != 200:
                    logger.error(f"Failed to transfer call: {response.status} {response.reason}")
                    raise Exception("failed to update call")
                else:
                    return await response.json()

    async def run(
        self, action_input: ActionInput[TransferCallParameters]
    ) -> ActionOutput[TransferCallResponse]:
        twilio_call_sid = self.get_twilio_sid(action_input)

        phone_number = self.action_config.get_phone_number(action_input)
        sanitized_phone_number = sanitize_phone_number(phone_number)

        if action_input.user_message_tracker is not None:
            await action_input.user_message_tracker.wait()

        logger.info("Finished waiting for user message tracker, now attempting to transfer call")

        if self.conversation_state_manager.transcript.was_last_message_interrupted():
            logger.info("Last bot message was interrupted, not transferring call")
            return ActionOutput(
                action_type=action_input.action_config.type,
                response=TransferCallResponse(success=False),
            )

        await self.transfer_call(twilio_call_sid, sanitized_phone_number)

        return ActionOutput(
            action_type=action_input.action_config.type,
            response=TransferCallResponse(success=True),
        )


class VonageTransferCall(
    VonagePhoneConversationAction[
        TransferCallbotcallActionConfig, TransferCallParameters, TransferCallResponse
    ]
):
    description: str = FUNCTION_DESCRIPTION
    response_type: Type[TransferCallResponse] = TransferCallResponse
    conversation_state_manager: VonagePhoneConversationStateManager

    @property
    def parameters_type(self) -> Type[TransferCallParameters]:
        if self.action_config.phone_number:
            return TransferCallEmptyParameters
        else:
            return TransferCallRequiredParameters

    def __init__(self, action_config: TransferCallbotcallActionConfig):
        super().__init__(
            action_config,
            quiet=QUIET,
            is_interruptible=IS_INTERRUPTIBLE,
            should_respond=SHOULD_RESPOND,
        )

    async def run(
        self, action_input: ActionInput[TransferCallParameters]
    ) -> ActionOutput[TransferCallResponse]:
        if action_input.user_message_tracker is not None:
            await action_input.user_message_tracker.wait()
        self.conversation_state_manager.mute_agent()

        phone_number = self.action_config.get_phone_number(action_input)
        sanitized_phone_number = sanitize_phone_number(phone_number)

        if self.conversation_state_manager.get_direction() == "outbound":
            agent_phone_number = self.conversation_state_manager.get_from_phone()
        else:
            agent_phone_number = self.conversation_state_manager.get_to_phone()

        await self.conversation_state_manager.create_vonage_client().update_call(
            vonage_uuid=self.get_vonage_uuid(action_input),
            new_ncco=[
                {
                    "action": "connect",
                    "timeout": "45",
                    "from": agent_phone_number,
                    "endpoint": [
                        {
                            "type": "phone",
                            "number": sanitized_phone_number,
                        }
                    ],
                }
            ],
        )

        return ActionOutput(
            action_type=action_input.action_config.type,
            response=TransferCallResponse(success=True),
        )


class PlivoTransferCall(
    PlivoPhoneConversationAction[
        TransferCallbotcallActionConfig, TransferCallParameters, TransferCallResponse
    ]
):
    description: str = FUNCTION_DESCRIPTION
    response_type: Type[TransferCallResponse] = TransferCallResponse
    conversation_state_manager: PlivoPhoneConversationStateManager

    @property
    def parameters_type(self) -> Type[TransferCallParameters]:
        if self.action_config.phone_number:
            return TransferCallEmptyParameters
        else:
            return TransferCallRequiredParameters

    def __init__(
        self,
        action_config: TransferCallbotcallActionConfig,
    ):
        super().__init__(
            action_config,
            quiet=QUIET,
            is_interruptible=False,
            should_respond=SHOULD_RESPOND,
        )

    async def stop_call_streams(self):
        plivo_call_sid = self.conversation_state_manager._plivo_phone_conversation.plivo_sid
        plivo_client = self.conversation_state_manager.create_plivo_client()

        url = "https://api.plivo.com/v1/Account/{auth_id}/Call/{call_uuid}/Stream/".format(
            auth_id=plivo_client.get_telephony_config().auth_id,
            call_uuid=plivo_call_sid,
        )

        async with AsyncRequestor().get_session() as session:
            async with session.delete(url, auth=plivo_client.auth) as response:
                if response.status != 204:
                    logger.error(f"Failed to stop call streams: {response.status} {response.reason}")
                else:
                    return await response.json()


    async def transfer_call(self, to_phone: str):
        plivo_call_sid = self.conversation_state_manager._plivo_phone_conversation.plivo_sid
        plivo_client = self.conversation_state_manager.create_plivo_client()

        url = "https://api.plivo.com/v1/Account/{auth_id}/Call/{call_uuid}/".format(
            auth_id=plivo_client.get_telephony_config().auth_id,
            call_uuid=plivo_call_sid,
        )

        payload = {
            "legs": "aleg",
            "aleg_url": f"https://{os.environ['BASE_URL']}/plivo/transfer/{plivo_call_sid}/{to_phone}",
            "aleg_method": "GET",
        }

        async with AsyncRequestor().get_session() as session:
            async with session.post(url, data=payload, auth=plivo_client.auth) as response:
                if response.status != 202:
                    logger.error(f"Failed to transfer call: {response.status} {response.reason}")
                    raise Exception("failed to transfer call")
                else:
                    await self.stop_call_streams()
                    return await response.json()

    async def run(
        self, action_input: ActionInput[TransferCallParameters]
    ) -> ActionOutput[TransferCallResponse]:

        phone_number = self.action_config.get_phone_number(action_input)
        logger.info(f"Phone number: {phone_number}")
        # sanitized_phone_number = sanitize_phone_number(phone_number)
        # logger.info(f"Sanitized phone number: {sanitized_phone_number}")
        if phone_number.startswith("+"):
            sanitized_phone_number=phone_number
        else:
            sanitized_phone_number = f"+91{phone_number}"

        logger.info(f"Sanitized phone number: {sanitized_phone_number}")
        if action_input.user_message_tracker is not None:
            await action_input.user_message_tracker.wait()

        logger.info("Finished waiting for user message tracker, now attempting to transfer call")

        if self.conversation_state_manager.transcript.was_last_message_interrupted():
            logger.info("Last bot message was interrupted, not transferring call")
            return ActionOutput(
                action_type=action_input.action_config.type,
                response=TransferCallResponse(success=False),
            )

        await self.transfer_call(sanitized_phone_number)

        return ActionOutput(
            action_type=action_input.action_config.type,
            response=TransferCallResponse(success=True),
        )
    

class ExotelTransferCall(
    ExotelPhoneConversationAction[
        TransferCallbotcallActionConfig, TransferCallParameters, TransferCallResponse
    ]
):
    description: str = FUNCTION_DESCRIPTION
    response_type: Type[TransferCallResponse] = TransferCallResponse
    conversation_state_manager: ExotelPhoneConversationStateManager

    @property
    def parameters_type(self) -> Type[TransferCallParameters]:
        if self.action_config.phone_number:
            return TransferCallEmptyParameters
        else:
            return TransferCallRequiredParameters

    def __init__(
        self,
        action_config: TransferCallbotcallActionConfig,
    ):
        super().__init__(
            action_config,
            quiet=QUIET,
            is_interruptible=False,
            should_respond=SHOULD_RESPOND,
        )
        

    async def run(
        self, action_input: ActionInput[TransferCallParameters]
    ) -> ActionOutput[TransferCallResponse]:

        phone_number = self.action_config.get_phone_number(action_input)
        sanitized_phone_number = sanitize_phone_number(phone_number)
        print(sanitized_phone_number)
        if sanitized_phone_number.startswith("+91"):
            sanitized_phone_number=sanitized_phone_number
        else:
            sanitized_phone_number = f"+{sanitized_phone_number}"
        
        print(sanitized_phone_number)
        
        transfer_id = CONCURRENT_TRANSFER_TRACKER.add_transfer(sanitized_phone_number,conversation_state_manager=self.conversation_state_manager, call_sid=self.conversation_state_manager._exotel_phone_conversation.exotel_sid)

        if action_input.user_message_tracker is not None:
            await action_input.user_message_tracker.wait()

        logger.info("Finished waiting for user message tracker, now attempting to transfer call")

        if self.conversation_state_manager.transcript.was_last_message_interrupted():
            logger.info("Last bot message was interrupted, not transferring call")
            return ActionOutput(
                action_type=action_input.action_config.type,
                response=TransferCallResponse(success=False),
            )

        try:
            # After successful transfer, you may want to terminate the current session
            if hasattr(self.conversation_state_manager, "session") and self.conversation_state_manager.session:
                await self.conversation_state_manager.session.close()
                logger.info("Session terminated after successful transfer")

            if self.conversation_state_manager._exotel_phone_conversation.ws:
                await self.conversation_state_manager._exotel_phone_conversation.ws.close()
                logger.info("Websocket connection closed successfully")
            
            return ActionOutput(
                action_type=action_input.action_config.type,
                response=TransferCallResponse(
                    success=True,
                    call_sid=self.conversation_state_manager._exotel_phone_conversation.exotel_sid
                ),
            )
        except Exception as e:
            logger.error(f"Error during call transfer: {str(e)}")
            return ActionOutput(
                action_type=action_input.action_config.type,
                response=TransferCallResponse(success=False),
            )

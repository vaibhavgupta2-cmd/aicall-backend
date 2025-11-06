from typing import Dict, Optional
import os
import aiohttp
from loguru import logger
 
from botcall.streaming.models.telephony import ExotelConfig
from botcall.streaming.telephony.client.abstract_telephony_client import AbstractTelephonyClient
from botcall.streaming.telephony.templater import get_connection_twiml
from botcall.streaming.utils.async_requester import AsyncRequestor
from backend_fastapi.ConversationQueue import get_conversation_store
 
 
class ExotelBadRequestException(ValueError):
     pass
 
 
class ExotelClient(AbstractTelephonyClient):
     def __init__(
         self,
         base_url: str,
         maybe_exotel_config: Optional[ExotelConfig] = None,
     ):
         self.exotel_config = maybe_exotel_config or ExotelConfig(
             auth_id=os.environ["EXOTEL_API_KEY"],
             auth_token=os.environ["EXOTEL_API_TOKEN"],
             account_app_id=os.environ["EXOTEL_APP_ID"],
             account_sid=os.environ["EXOTEL_SID"],
             subdomain=os.environ["EXOTEL_SUBDOMAIN"],
         )
         super().__init__(base_url=base_url)
 
     def get_telephony_config(self):
         return self.exotel_config
 
     async def create_call(
         self,
         conversation_id: str,
         to_phone: str,
         from_phone: str,
         record: bool = False,
         digits: Optional[str] = None,
         telephony_params: Optional[Dict[str, str]] = None,
     ) -> str:
         """
         Create a call using Exotel's API
         
         Args:
             conversation_id: Unique identifier for the conversation
             to_phone: Customer's phone number (will be called first)
             from_phone: Exotel number (CallerId)
             record: Whether to record the call (currently not used)
             digits: Digits to send (currently not used)
             telephony_params: Additional parameters for the call
             
         Returns:
             The call SID from Exotel's response
         """
         conversationStore = get_conversation_store()
         if not conversationStore:
             raise RuntimeError("Conversation queue is not initialized.")
         conversationStore.create_conversation(conversation_id)
         # Format phone numbers according to Exotel requirements
         
         exotel_app_url = f"http://my.in.exotel.com/{self.exotel_config.account_sid}/exoml/start_voice/{self.exotel_config.account_app_id}"
         
         data = {
             "From": to_phone,
             "CallerId": from_phone,
             "CallType": "trans",
             "Url": exotel_app_url,
             "StatusCallback": f"https://{self.base_url}/recordings/{conversation_id}"
         }
         
         # Add optional parameters if provided
         if telephony_params:
             if "TimeLimit" in telephony_params:
                 data["TimeLimit"] = telephony_params["TimeLimit"]
             if "TimeOut" in telephony_params:
                 data["TimeOut"] = telephony_params["TimeOut"]
             if "StatusCallback" in telephony_params:
                 data["StatusCallback"] = telephony_params["StatusCallback"]
             if "CustomField" in telephony_params:
                 data["CustomField"] = telephony_params["CustomField"]
 
         logger.info(
             f"Creating call to {to_phone} from {from_phone} with data: {data}"
         )
         
         url = f"https://{self.exotel_config.auth_id}:{self.exotel_config.auth_token}@{self.exotel_config.subdomain}/v1/Accounts/{self.exotel_config.account_sid}/Calls/connect"
         
         async with AsyncRequestor().get_session().post(
             url,
             data=data,
         ) as response:
             if not response.ok:
                 conversationStore.delete_conversation(conversation_id)
                 if response.status == 400:
                     response_text = await response.text()
                     logger.error(
                         f"Failed to create call: {response.status} {response.reason} {response_text}"
                     )
                     raise ExotelBadRequestException(
                         "Telephony provider rejected call; this is usually due to a bad/malformed number. "
                         "If this persists, and you're sure that the number is well-formed, "
                         "please contact us."
                     )
                 elif response.status == 429:
                     raise ExotelBadRequestException(
                         "Rate limit exceeded. The API is limited to 200 calls per minute."
                     )
                 else:
                    raise RuntimeError(f"Failed to create call: {response.status} {response.reason}")
             
             # Parse XML response to extract call SID
             response_text = await response.text()
             import xml.etree.ElementTree as ET
             root = ET.fromstring(response_text)
             call_sid = root.find(".//Sid").text
             conversationStore.update_conversation(conversation_id=conversation_id, callsid=call_sid)
             return call_sid
 
     # def get_connection_twiml(self, conversation_id: str):
     #     # This might need to be adapted for Exotel's specific requirements
     #     return get_connection_twiml(call_id=conversation_id, base_url=self.base_url)
 
     async def end_call(self, call_sid):
         return True
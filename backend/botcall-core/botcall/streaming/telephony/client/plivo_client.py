import os
from typing import Dict, Optional
from urllib.parse import urlencode, urlunparse

import aiohttp
from loguru import logger
from requests.auth import HTTPBasicAuth
from botcall.streaming.models.telephony import PlivoConfig
from botcall.streaming.telephony.client.abstract_telephony_client import AbstractTelephonyClient
from botcall.streaming.telephony.templater import get_connection_plivoxml
from botcall.streaming.utils.async_requester import AsyncRequestor


class PlivoBadRequestException(ValueError):
    pass


class PlivoClient(AbstractTelephonyClient):

    def __init__(
        self,
        base_url: str,
        maybe_plivo_config: Optional[PlivoConfig] = None,
    ):
        self.plivo_config = maybe_plivo_config or PlivoConfig(
            auth_id=os.environ["PLIVO_AUTH_ID"],
            auth_token=os.environ["PLVIO_AUTH_TOKEN"],
        )
        self.auth = aiohttp.BasicAuth(
            login=self.plivo_config.auth_id,
            password=self.plivo_config.auth_token,
        )

        super().__init__(base_url=base_url)

    def get_telephony_config(self):
        return self.plivo_config

    async def create_call(
        self,
        conversation_id: str,
        to_phone: str,
        from_phone: str,
        record: bool = False,  # currently no-op
        digits: Optional[str] = None,  # currently no-op
        telephony_params: Optional[Dict[str, str]] = None,
    ) -> str:
        params = {
            "xml": self.get_connection_plivoxml(conversation_id=conversation_id).body.decode(
                "utf-8"
            )
        }

        data = {
            "answer_url": f"https://{self.base_url}/plivo_xml?{urlencode(params)}",
            "to": f"{to_phone}",
            "from": f"{from_phone}",
            **(telephony_params or {}),
        }
        print(data)
        if digits:
            data["SendDigits"] = digits
        async with AsyncRequestor().get_session().post(
            f"https://api.plivo.com/v1/Account/{self.plivo_config.auth_id}/Call/",
            auth=self.auth,
            data=data,
        ) as response:
            if not response.ok:
                if response.status == 400:
                    logger.error(
                        f"Failed to create call: {response.status} {response.reason} {await response.json()}"
                    )
                    print(
                        f"Failed to create call: {response.status} {response.reason} {await response.json()}"
                    )
                    raise PlivoBadRequestException(
                        "Telephony provider rejected call; this is usually due to a bad/malformed number. "
                        "If this persists, and you're sure that the number is well-formed, "
                        "please contact us."
                    )
                raise RuntimeError(f"Failed to create call: {response.status} {response.reason}")
            response = await response.json()
            # print("Call start response: ",response)
            return response["request_uuid"] #it is plivo call_uuid

    def get_connection_plivoxml(self, conversation_id: str):
        return get_connection_plivoxml(call_id=conversation_id, base_url=self.base_url)

    async def end_call(self, plivo_sid):
        async with AsyncRequestor().get_session().delete(
             f"https://api.plivo.com/v1/Account/{self.plivo_config.auth_id}/Call/{plivo_sid}",
             auth=self.auth,
         ) as response:
             if not response.ok:
                 logger.error(
                     f"Failed to end call: {response.status} {response.reason} {await response.json()}"
                 )
                 # raise RuntimeError(f"Failed to end call: {response.status} {response.reason}")
             response = await response.json()
             return not response or not "status" in response or response["status"] == "completed"


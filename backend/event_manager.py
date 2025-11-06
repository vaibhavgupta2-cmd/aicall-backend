import json
from time import time
from typing import List, Optional
import requests
import plivo
from loguru import logger
from openai import OpenAI
from py_types import CallStatus, TExtractionField
from py_types.api.agent import get_agent_from_id
from py_types.api.call import get_call_from_id, update_call
from botcall.streaming.models.events import (
    Event,
    EventType,
    PhoneCallConnectedEvent,
    PhoneCallDidNotConnectEvent,
    PhoneCallEndedEvent,
    RecordingEvent,
    PhoneCallTransferedEvent,
)
from botcall.streaming.models.transcript import TranscriptCompleteEvent
from botcall.streaming.utils.events_manager import EventsManager
from backend_fastapi.call_manager import CallManager
import os

base_prompt = """
You are a transcript analyzer. You are given a transcript between a telecaller bot and a human. If ever referred to as user, or human, or client, or anything alike, refer to the human. Given the transcript of their talk, extract the following fields, and give an output in the JSON format specified below. Do not include the "description" field in the output JSON.

The output json should contain a list of objects, which contain only the "name" and "value" fields. The list should be returned under the key "data". If it is a yes/no field, answer it as true/false, and return it as a boolean type. 

IMPORTANT: You must return ALL extraction fields specified below. If any field cannot be found or determined from the transcript, return an empty value for that field:
- For text fields: return empty string ""
- For number fields: return 0
- For date fields: return empty string ""

LANGUAGE REQUIREMENT: All extracted field values must be returned in English. If any information in the transcript is in another language, translate it to English before including it in the output.

Refer to the format below:

{fields}
"""

llm = OpenAI()


def process_transcript(transcript: str, fields: List[TExtractionField]):
    field_json = []
    for field in fields:
        field_json.append(
            {
                "name": field.name,
                "description": field.description,
                "value": "<fill this in>",
            }
        )

    prompt = base_prompt.replace("{fields}", json.dumps(field_json))

    completion = llm.chat.completions.create(
        messages=[
            {
                "role": "system",
                "content": prompt,
            },
            {"role": "user", "content": transcript},
        ],
        response_format={"type": "json_object"},
        model="gpt-4o-2024-05-13",
    )

    res = completion.choices[0].message.content

    res = json.loads(res.strip())["data"]

    return res


def set_transcript(call_id, transcript: str):
    try:
        # Here we get the call from the "calls" collection
        # and then set the transcript field to the transcript

        update_call(call_id, transcript=transcript)
        # Now, here we also want to start the extraction task
        # Which is to take the extraction fields and then extract them from the transcript

        call = get_call_from_id(call_id)

        agent_id = call.agentId

        agent = get_agent_from_id(agent_id)

        try:
            processed_fields = process_transcript(
                transcript,
                agent.extractionFields,
            )

            # print(processed_fields)

            update_call(
                call_id,
                extractionFieldsValues=processed_fields,
            )
        except Exception as e:
            logger.error(f"[{call_id}]: Error processing transcript: {e}")

    except Exception as e:
        logger.error(f"[{call_id}]: Error setting transcript: {e}")


def set_call_completed(call_id, duration):
    try:
        # Here we get the call from the "calls" collection
        # and then set the status field to "COMPLETED"
        update_call(call_id, status=CallStatus.COMPLETED, duration=duration)
        

        call = get_call_from_id(call_id)

        if call.callbackWebhook:
            # Here we need to make a POST request to the callback webhook
            # with the call details
            try:
                # Make the POST request
                model = call.model_dump(exclude_none=True)
                model["uid"] = call_id

                resp = requests.post(call.callbackWebhook, json=model)
                logger.info(
                    f"[{call_id}]: Callback webhook made. Status code: {resp.status_code}"
                )
            except Exception as e:
                logger.error(
                    f"[{call_id}]: Error making POST request to callback webhook: {e}"
                )
            pass
    except Exception as e:
        logger.error(f"[{call_id}]: Error setting call completed: {e}")


def set_call_started(call_id):
    try:
        # Here we get the call from the "calls" collection
        # and then set the status field to "STARTED"

        update_call(call_id, status=CallStatus.ONGOING, timestamp=round(time()))
    except Exception as e:
        logger.error(f"[{call_id}]: Error setting call started: {e}")


def set_call_failed(call_id, reason: str = "Unknown reason"):
    try:
        # Here we get the call from the "calls" collection
        # and then set the status field to "FAILED"
        update_call(
            call_id,
            status=CallStatus.FAILED,
            failureReason=reason if reason else "Unknown reason",
        )
    except Exception as e:
        logger.error(f"[{call_id}]: Error setting call failed: {e}")

def set_call_transfered(call_id):
    try:
        # Here we get the call from the "calls" collection
        # and then set the status field to "FAILED"
        update_call(
            call_id,
            status=CallStatus.TRANSFERED,
        )
    except Exception as e:
        logger.error(f"[{call_id}]: Error setting call failed: {e}")

def set_call_recording(call_id, record_url):
    try:
        # Here we get the call from the "calls" collection
        # and then set the status field to "FAILED"
        
        update_call(
            call_id,
            record_url=record_url
        )
        logger.info(f"Successfully set the Recording url: {record_url}")
    except Exception as e:
        logger.error(f"[{call_id}]: Error setting call failed: {e}")


def start_recording(call_id):
    pass

def stop_recording(call_id):
    pass

# set_transcript(
#     "Aucws95wXCFaYn3VYO2S",
#     "BOT: Hi, my name is John, I'm talking from ABC Bank. Am I speaking to Dhruman?HUMAN:  Yeah, my name is रोहन, hi रोहन.BOT: Hello, Rohan. I'm calling to remind you that your EMI of Rs.BOT: 10,000 is due in 3 days.BOT: Have you made the necessary arrangements to ensure the payment is made on time?HUMAN:  Yes, I remember my payment is due in three days. I might be one week get through.BOT: I understand, Rohan.BOT: It's important to make the payment on time to avoid any late fees or additional charges.BOT: Is there anything I can assist you with to ensure the payment is made on schedule?HUMAN:  How much interest would I have to pay? I remember my payment but how much interest would I have to pay if I pay it late?BOT: If the EMI payment is made after the due date, a 3% interest charge will be levied on the total EMI amount.BOT: It's important to make the payment on time to avoid incurring any extra charges.BOT: Can I help you with any further information?HUMAN:  I think that's it.BOT: Alright, Rohan. Please do not hesitate to contact us if you have any further questions or need assistance with your EMI payment.BOT: Have a great day!HUMAN:  Thank you.BOT: -",
# )


class SeedsAIEventsManager(EventsManager):
    def __init__(self):
        self.callManager = CallManager()
        self.plivo_client = plivo.RestClient(os.environ['PLIVO_AUTH_ID'],os.environ['PLIVO_AUTH_TOKEN'])
        super().__init__(
            [
                EventType.TRANSCRIPT_COMPLETE,
                EventType.PHONE_CALL_ENDED,
                EventType.PHONE_CALL_DID_NOT_CONNECT,
                EventType.PHONE_CALL_CONNECTED,
                EventType.RECORDING,
                EventType.Phone_CALL_TRANSFERRED,
            ]
        )

    async def handle_event(self, event: Event):
        if isinstance(event, TranscriptCompleteEvent):
            transcript = event.transcript.to_string()
            call_id = event.conversation_id
            logger.info(f"[{call_id}]: Call ended. Saving transcript")
            set_transcript(call_id, transcript)
        elif isinstance(event, PhoneCallEndedEvent):
            call_id = event.conversation_id
            logger.info(f"[{call_id}]: Call completed successfully.")
            # if event.provider == "plivo":
            #     resp = self.plivo_client.calls.record_stop(call_uuid=call_id)

            set_call_completed(call_id, int(event.conversation_minutes * 60))
            await self.callManager.remove_call(call_id)
        elif isinstance(event, PhoneCallDidNotConnectEvent):
            call_id = event.conversation_id
            logger.info(f"[{call_id}]: Call failed.")
            set_call_failed(
                call_id, event.telephony_status if event.telephony_status else None
            )
            await self.callManager.remove_call(call_id)
        elif isinstance(event, PhoneCallConnectedEvent):
            call_id = event.conversation_id
            provider = event.provider
            if provider=="plivo":
                resp = self.plivo_client.calls.record(call_uuid=event.call_uuid,time_limit="3600")
                set_call_recording(call_id,resp["url"])
            logger.info(f"[{call_id}]: Call started.")
            set_call_started(call_id)
        elif isinstance(event,PhoneCallTransferedEvent):
            call_id = event.conversation_id
            logger.info(f"[{call_id}]: Call Transfered.")
            set_call_transfered(call_id)


import asyncio
from datetime import datetime, timedelta
import os
from . import outbound_call
from dotenv import load_dotenv
from loguru import logger
from py_types import CallStatus, TAgent, TCall
from py_types.api.agent import get_agent_from_id
from py_types.api.call import get_calls_from_status, update_call,get_calls_from_status_and_campaign
from py_types.api.customer import get_customer_from_id

load_dotenv()


agents: dict[str, TAgent] = {}


def get_agent(agent_id: str):
    if agent_id not in agents:
        agents[agent_id] = get_agent_from_id(agent_id)

    return agents[agent_id]


async def process_call(call: TCall):
    agent = get_agent_from_id(call.agentId)

    if not agent:
        raise f"Agent not found for call {call.uid}"

    promptTemplate = agent.promptTemplate

    if call.status.value == CallStatus.PENDING.value:
        prompt = f"{promptTemplate}"
        initial_msg = agent.initialMessage
        extraction_fields = agent.extractionFields

        customer = get_customer_from_id(call.customerId)

        for field in call.fields:
            prompt = prompt.replace("{" + field.name + "}", field.value)
            initial_msg = initial_msg.replace("{" + field.name + "}", field.value)
            for i  in range(len(extraction_fields)):
                extraction_fields[i].description = extraction_fields[i].description.replace("{" + field.name + "}", field.value)
                extraction_fields[i].name = extraction_fields[i].name.replace("{" + field.name + "}", field.value)

        # logger.info(f"Call ID: {call.uid} => {call}")
        logger.info(f"[{call.uid}]: Making call to {customer.phone}")

        await outbound_call.make_call(
            call_id=call.uid,
            to_phone="+91" + customer.phone,
            phone=call.fromPhone,
            prompt_preamble=prompt,
            initial_message=initial_msg,
            llm_type=agent.llmType,
            tts_type=agent.ttsType,
            tts_voice=agent.ttsVoice,
            stt_type=agent.sttType,
            stt_language_id=agent.sttLanguageId,
            filler_type=agent.fillerWords,
            actions=agent.actions,
            ignore_utterance=agent.ignoreUtterance,
            typing_noise=agent.bgNoise,
            idleTimeout=agent.idleTimeout,
            modelId=agent.modelId
        )
    update_call(call.uid, status=CallStatus.RINGING.value)


async def check_calls(id: str = None):
    logger.info("Checking calls")

    calls_ring = get_calls_from_status(CallStatus.RINGING)

    # Set them to FAILED, and failureReason as "Not Picked up"
    for call in calls_ring:
        call_id = call.uid

        try:
            update_call(
                call_id, status=CallStatus.FAILED.value, failureReason="Not Picked up"
            )
        except Exception as e:
            logger.error(f"[{call_id}]: Error processing RINGING call: {e}")

    calls = []
    if id:
        calls = get_calls_from_status_and_campaign(CallStatus.FAILED, id)
    else:
        calls = get_calls_from_status(CallStatus.PENDING)

    # Print the documents
    for call in calls:
        call_id = call.uid

        try:
            # logger.info(call_id)
            await process_call(call)
        except Exception as e:
            logger.error(f"[{call_id}]: Error processing call: {e}")

    logger.info("Done checking calls")



async def main():
    # every 5 minutes, call check_calls

    while True:
        await check_calls()

        # Get the next 5th Minute
        # So, if it is 12:02 right now, get the number of seconds left
        # Until it is 12:05
        # So it would be 180 seconds, not 300

        current_time = datetime.now()
        next_candle = (
            current_time + timedelta(minutes=(5 - current_time.minute % 5))
        ).replace(second=0, microsecond=0)
        time_to_wait = (next_candle - current_time).total_seconds()
        time_to_wait += 1

        logger.info(f"Sleeping for {time_to_wait} seconds")
        await asyncio.sleep(time_to_wait)


if __name__ == "__main__":
    asyncio.run(main())

# @app.post("/make-call/")
# async def make_call(callInfo: OutgoingCall):
#     await outbound_call.make_call(callInfo.phone_number, callInfo.prompt, callInfo.initial_msg)
#     return {"message": "Hello World"}


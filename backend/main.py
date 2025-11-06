# Standard library imports
import os
import time
from fastapi.responses import Response
from dotenv import load_dotenv
load_dotenv() # if running from python, this will load the local .env
# docker-compose will load the .env file by itself
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from py_types import CallStatus, TCall, TCreateCallDTO, TCustomer, TUser, TCallType
from py_types.api.agent import get_agent_from_id
from py_types.api.call import create_call
from py_types.api.customer import upsert_customer
from py_types.api.user import get_user_from_id
from pydantic import BaseModel
from fastapi import Request, Query, Header
import urllib.parse
from backend_fastapi.ConversationQueue import get_conversation_store

# Third-party imports
from fastapi import Depends, FastAPI, HTTPException, WebSocket, WebSocketDisconnect , status

# from gtts_synthesizer_factory import GTTSSynthesizerFactory
from loguru import logger

# Local application/library specific imports
from backend_fastapi.config_providers import get_inbound_config
from backend_fastapi.main import check_calls
from WebSocket_manager import WebSocketMessageType , ConversationManager
from botcall.streaming.agent.speller_agent import SpellerAgentFactory
from botcall.logging import configure_pretty_logging
from botcall.streaming.telephony.config_manager.redis_config_manager import (
    RedisConfigManager,
)
from botcall.streaming.telephony.server.base import (
    TelephonyServer,
)
from botcall.streaming.telephony.templater import get_connection_plivoxml
from botcall.streaming.action.transfer_call import CONCURRENT_TRANSFER_TRACKER
import nltk
from typing import Dict , List, Optional


print("Loading..")
nltk.download('punkt_tab')
from event_manager import SeedsAIEventsManager

configure_pretty_logging()

app = FastAPI(docs_url=None)

config_manager = RedisConfigManager()

BASE_URL = os.getenv("BASE_URL")

if not BASE_URL:
    raise ValueError("BASE_URL must be set in environment")


EventManager = SeedsAIEventsManager()

telephony_server = TelephonyServer(
    base_url=BASE_URL,
    config_manager=config_manager,
    agent_factory=SpellerAgentFactory(),
    # synthesizer_factory=GTTSSynthesizerFactory(),
    events_manager=EventManager,
)


app.include_router(telephony_server.get_router())

description = """
SeedsAI API helps you make calls to your customers.

## Authentication

This API uses **HTTP Basic Authentication**. You need to provide your username and API Key to access the API.  
The username is your user id and the API Key is your API Key. You can find both in your [SeedsAI dashboard](https://ai-call.seedsai.co/dashboard).  
  
Basic Auth:
- **Username**: Your user id
- **Password**: Your API Key
"""

api_app = FastAPI(
    title="SeedsAI AI Caller API",
    description=description,
    swagger_ui_parameters={"defaultModelsExpandDepth": -1},
)


security = HTTPBasic()


def get_api_user(credentials: HTTPBasicCredentials = Depends(security)) -> TUser:
    try:
        user = get_user_from_id(credentials.username)
    except Exception as e:
        logger.info(f"User not found: {credentials.username} * Error: {e}")
        raise HTTPException(
            status_code=401,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Basic"},
        )

    if user.apiKey != credentials.password:
        raise HTTPException(
            status_code=401,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Basic"},
        )

    return user


class TCallResponse(BaseModel):
    call: TCall

def is_valid_https_url(url):
    try:
        result = urllib.parse.urlparse(url)
        return result.scheme == "https" and result.netloc != ""
    except ValueError:
        return False
    
@api_app.get("/process_call")
async def add_call():
    # call this asynchrous function to process calls
    logger.debug("Handle trigger called!")
    await EventManager.callManager.handleTrigger()
    return {"message": "Processing calls"}

@api_app.get("/process_calls/{campaign_id}")
async def add_call(campaign_id : str):
    # call this asynchrous function to process calls
    logger.debug("Handle trigger called!")
    await EventManager.callManager.handleTrigger(campaign_id)
    return {"message": "Processing calls"}

@api_app.get("/retry_calls/{campaign_id}")
async def add_call(campaign_id : str):
    # call this asynchrous function to process calls
    await EventManager.callManager.handleTrigger(campaign_id)
    return {"message": "Retrying calls"}

@api_app.get("/retry_call/{call_id}")
async def add_call(call_id : str):
    # call this asynchrous function to process calls
    await EventManager.callManager.call_retry(call_id)
    return {"message": "Retrying call"}


@app.get("/exotel/connect")
async def exotel_connect(CallSid: Optional[str] = Query(None, description="Unique identifier of the call")):
     """
     Simple endpoint that returns the next conversation_id when Exotel calls it.
     Returns the conversation_id as plain text at the first position in the response.
     """
     # Get the conversation queue
     conversationStore = get_conversation_store()
     logger.info(f"Call Sid: {CallSid}")
     
     # Get the next conversation ID
     conversation_id = conversationStore.get_conversation_by_callsid(callsid=CallSid)
     
     if not conversation_id:
         logger.error("No conversation ID available in queue")
         # Return a default error message
         return {"url":f"wss://{BASE_URL}/connect_call/"}
     
     if conversation_id is not None:
         conversationStore.delete_conversation(conversation_id)
     
     logger.info(f"Returning conversation_id: {conversation_id}")
     
     # Return the conversation_id as plain text
     return {"url":f"wss://{BASE_URL}/connect_call/{conversation_id}"} 

@app.get("/exotel/passthru")
async def exotel_passthru(
    request: Request,
    CallSid: Optional[str] = Query(None, description="Unique identifier of the call"),
    CallFrom: Optional[str] = Query(None, description="Number from which call is made/received"),
    CallTo: Optional[str] = Query(None, description="Number being dialed/where call landed"),
    CallStatus: Optional[str] = Query(None, description="Status of the call"),
    Direction: Optional[str] = Query(None, description="Direction of call: incoming/outbound"),
    Created: Optional[str] = Query(None, description="Timestamp when call is created"),
    StartTime: Optional[str] = Query(None, description="Timestamp when call is started"),
    EndTime: Optional[str] = Query(None, description="End time of the call"),
    CallType: Optional[str] = Query(None, description="Type of call completion"),
    From: Optional[str] = Query(None, description="Caller number"),
    To: Optional[str] = Query(None, description="Destination number"),
    CurrentTime: Optional[str] = Query(None, description="Current server time"),
    DialCallDuration: Optional[int] = Query(None, description="Duration in seconds"),
    DialCallStatus: Optional[str] = Query(None, description="Status of second leg if connect applet used"),
    DialWhomNumber: Optional[str] = Query(None, description="Agent number dialed last"),
    digits: Optional[str] = Query(None, description="Input digits from Gather/IVR applet"),
    CustomField: Optional[str] = Query(None, description="Custom field from API call"),
    RecordingUrl: Optional[str] = Query(None, description="URL of conversation/voicemail recording"),
    OutgoingPhoneNumber: Optional[str] = Query(None, description="ExoPhone used to dial out"),
):
    """
    Concurrent-safe Exotel Passthru endpoint
    """
    
    try:
        logger.info(f"Received Exotel Passthru request from {request.client.host}")
        logger.info(f"Incoming CallSid: {CallSid}")
        
        if not CallSid:
            logger.warning("No CallSid provided in the request")
            raise HTTPException(
                status_code=status.HTTP_302_FOUND,
                detail="CallSid not provided"
            )
        
        # Check if this call is being tracked
        transfer_info = CONCURRENT_TRANSFER_TRACKER.get_transfer(CallSid)
        # For database: transfer_info = DB_TRANSFER_TRACKER.get_transfer(CallSid)
        
        if not transfer_info:
            logger.warning(f"CallSid {CallSid} not found in transfer tracker")
            raise HTTPException(
                status_code=status.HTTP_302_FOUND,
                detail="Call not found in transfer tracker"
            )
        
        if not transfer_info.transfer_initiated:
            logger.warning(f"Transfer was not initiated for CallSid {CallSid}")
            raise HTTPException(
                status_code=status.HTTP_302_FOUND,
                detail="Transfer was not successfully initiated"
            )
        
        logger.info(f"Valid transfer call found - processing {CallSid}")
        
        # Parse digits
        clean_digits = digits.strip('"') if digits else None
        
        # Build call data
        call_data = {
            "call_sid": CallSid,
            "call_from": CallFrom,
            "call_to": CallTo,
            "call_status": CallStatus,
            "direction": Direction,
            "created": Created,
            "start_time": StartTime,
            "end_time": EndTime,
            "call_type": CallType,
            "from_number": From,
            "to_number": To,
            "current_time": CurrentTime,
            "dial_call_duration": DialCallDuration,
            "dial_call_status": DialCallStatus,
            "dial_whom_number": DialWhomNumber,
            "digits": clean_digits,
            "custom_field": CustomField,
            "recording_url": RecordingUrl,
            "outgoing_phone_number": OutgoingPhoneNumber,
        }
        
        # Parse Legs array
        legs_data = []
        query_params = dict(request.query_params)
        leg_index = 0
        while True:
            leg_prefix = f"Legs[{leg_index}]"
            leg_found = False
            leg_info = {}
            
            for key, value in query_params.items():
                if key.startswith(leg_prefix):
                    leg_found = True
                    param_name = key.replace(f"{leg_prefix}[", "").replace("]", "")
                    leg_info[param_name.lower()] = value
            
            if not leg_found:
                break
                
            legs_data.append(leg_info)
            leg_index += 1
        
        if legs_data:
            call_data["legs"] = legs_data
        
        logger.info(f"Processing call data for transfer: {call_data}")
        
        # Update transfer with call completion info
        CONCURRENT_TRANSFER_TRACKER.update_transfer(
            call_sid=CallSid,
            transfer_initiated=True,
            call_status=CallStatus or "",
            call_duration=DialCallDuration or "",
            call_end_time=EndTime or "",
            recording_url=RecordingUrl or ""
        )
        
        return {
            "status": "success",
            "message": "Call data processed successfully",
            "call_sid": CallSid,
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error processing Exotel Passthru: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_302_FOUND,
            detail=f"Error processing call data: {str(e)}"
        )


@app.get("/exotel/connect-applet")
async def exotel_connect_applet(
    request: Request,
    # Header parameter
    exotel_version: Optional[str] = Header(None, alias="Exotel-Version"),
    
    # Required parameters
    CallSid: Optional[str] = Query(None, description="Unique identifier of the call"),
    CallFrom: Optional[str] = Query(None, description="Number from which call is made/received"),
    CallTo: Optional[str] = Query(None, description="Number being dialed/where call landed"),
    Direction: Optional[str] = Query(None, description="Direction of call: incoming/outbound-dial"),
    Created: Optional[str] = Query(None, description="Timestamp when call is created"),
    StartTime: Optional[str] = Query(None, description="Timestamp when call is started"),
    EndTime: Optional[str] = Query(None, description="End time of the call"),
    CallType: Optional[str] = Query(None, description="Type of call completion"),
    From: Optional[str] = Query(None, description="Caller number"),
    To: Optional[str] = Query(None, description="Destination number"),
    CurrentTime: Optional[str] = Query(None, description="Current server time"),
    flow_id: Optional[str] = Query(None, description="Flow id associated with the call"),
    
    # Optional parameters (condition-based)
    DialCallDuration: Optional[int] = Query(None, description="Duration in seconds"),
    DialCallStatus: Optional[str] = Query(None, description="Status of second leg if connect applet used"),
    DialWhomNumber: Optional[str] = Query(None, description="Agent number dialed last"),
    digits: Optional[str] = Query(None, description="Input digits from Gather/IVR applet"),
    CustomField: Optional[str] = Query(None, description="Custom field from API call"),
    RecordingUrl: Optional[str] = Query(None, description="URL of voicemail recording"),
):
    """
    Exotel Connect Applet endpoint to receive call details and return connect parameters.
    
    This endpoint receives call information from Exotel via GET request
    and returns JSON response with connect applet configuration.
    """
    
    try:
        # Log the incoming request
        logger.info(f"Received Exotel Connect Applet request from {request.client.host}")
        logger.info(f"Exotel-Version: {exotel_version}")
        
        transfer_info = CONCURRENT_TRANSFER_TRACKER.get_transfer(CallSid)
        
        # Build call data dictionary
        call_data = {
            "call_sid": CallSid,
            "call_from": CallFrom,
            "call_to": CallTo,
            "direction": Direction,
            "created": Created,
            "start_time": StartTime,
            "end_time": EndTime,
            "call_type": CallType,
            "from_number": From,
            "to_number": To,
            "current_time": CurrentTime,
            "flow_id": flow_id,
            "dial_call_duration": DialCallDuration,
            "dial_call_status": DialCallStatus,
            "dial_whom_number": DialWhomNumber,
            "custom_field": CustomField,
            "recording_url": RecordingUrl,
        }
        
        # Log call data for debugging
        logger.info(f"Call Data: {call_data}")
        
        # Get connect configuration based on your business logic
        connect_config ={
                            "fetch_after_attempt":False,       
                            "destination": {            
                                "numbers":[transfer_info.phone_number]       
                                },           
                            "record": True,      
                            "recording_channels":"dual",      
                            "max_ringing_duration":45,      
                            "max_conversation_duration":4500,      
                            "music_on_hold": {           
                                "type":"operator_tone"      
                                },      
                            "start_call_playback": {           
                                "playback_to":"both",           
                                "type":"text",           
                                "value":"Please wait while we connect you to Agent"      
                            }
                            }
        
        CONCURRENT_TRANSFER_TRACKER.remove_transfer(CallSid)
        return connect_config
        
    except Exception as e:
        logger.error(f"Error processing Exotel Connect Applet: {str(e)}")
        # Return error response - this will trigger fallback URL if configured
        raise HTTPException(status_code=500, detail=f"Internal server error: {str(e)}")



@app.post("/inbound/{agent_id}")
async def handle_inbound_call(agent_id: str, request: Request):
    body = await request.body()
    query_params = request.query_params

    logger.info(f"Request body: {body}")

    # parse number from body
    parsed_body = urllib.parse.parse_qs(body.decode('utf-8'))
    to_phone = parsed_body.get("To", [None])[0]
    from_phone = parsed_body.get("From", [None])[0]
    call_uuid = parsed_body.get("CallUUID", [None])[0]
    print
    logger.info(f"Query params: {query_params}")

    agent_info = get_agent_from_id(agent_id)
    call_config  = get_inbound_config(agent_info,from_phone,to_phone, call_uuid)

    customer_id = f"customer_{agent_info.organisationId}_{from_phone}"
    # Create the customer if it does not exist
    customer = upsert_customer(
        customer=TCustomer(
            phone=from_phone, uid=customer_id, organisationId=agent_info.organisationId
        )
    )
    call = create_call(TCall(
        organisationId=agent_info.organisationId,
        status=CallStatus.PENDING,
        createdAt=round(time.time()),
        customerId=customer.uid,
        agentId=agent_id,
        fields=[],
        uid="0",
        aliasedId=call_uuid,
        callbackWebhook=None,
        callType=TCallType.INBOUND
    ))
    
    await config_manager.save_config(call.uid, call_config)
    return get_connection_plivoxml(base_url=BASE_URL, call_id=call.uid)
    

@api_app.post("/call", response_model=TCallResponse, response_model_exclude_none=True)
def add_call(
    call: TCreateCallDTO, user: TUser = Depends(get_api_user)
) -> TCallResponse:
    # Fields that are not required, which will be set by the server
    # - Status
    # - Uid
    # - OrganisationId

    phone_no = call.phoneNo

    # Check if phone_no is correctly formatted
    # No spaces, no - + or any other characters

    if not phone_no.isdigit():
        raise HTTPException(status_code=400, detail="Phone number must be all digits")

    if call.callbackWebhook and not is_valid_https_url(call.callbackWebhook):
        raise HTTPException(status_code=400, detail="Invalid callbackWebhook URL")

    # Check if the agent exists by getting it
    try:
        agent = get_agent_from_id(call.agentId)

        assert agent is not None
        assert agent.organisationId == user.organisationId
    except:
        raise HTTPException(status_code=400, detail="Agent not found")

    # Here, now we need to check if the agent fields match the call fields
    fields_provided = [field.name for field in call.fields]
    fields_required = [field.name for field in agent.fields]

    missing_fields = set(fields_required) - set(fields_provided)

    if missing_fields:
        raise HTTPException(status_code=400, detail=f"Missing fields: {missing_fields}")

    customer_id = f"customer_{agent.organisationId}_{phone_no}"

    # Create the customer if it does not exist
    customer = upsert_customer(
        customer=TCustomer(
            phone=phone_no, uid=customer_id, organisationId=agent.organisationId
        )
    )

    # call.customerId = customer.uid
    created_call = TCall(
        organisationId=user.organisationId,
        status=CallStatus.PENDING,
        createdAt=round(time.time()),
        customerId=customer.uid,
        agentId=agent.uid,
        fields=call.fields,
        uid="0",
        aliasedId=call.aliasedId,
        callbackWebhook=call.callbackWebhook,
    )

    # Add the call to the database
    created_call = create_call(created_call)

    return TCallResponse(call=created_call)


app.mount("/api", api_app)


conversation_manager = ConversationManager()

@app.websocket("/ws/{client_id}")
async def websocket_endpoint(websocket: WebSocket, client_id: str):
    await websocket.accept()
    logger.info("client connected")
    handler = None

    try:
        # Create conversation handler
        handler = await conversation_manager.create_conversation(client_id, websocket)
        
        # Send READY message
        await websocket.send_json({"type": WebSocketMessageType.READY.value})

        async for message in websocket.iter_json():
            message_type = message.get("type")
            
            if message_type == WebSocketMessageType.START.value:
                if conversation_manager.get_conversation(client_id)[1]:
                    continue
                logger.info(f"Initializing conversation for client {client_id}")
                await handler.initialize_services(message["agent_config"])
                conversation_manager.active_conversations[client_id] = [handler, True]
                
            elif message_type == WebSocketMessageType.AUDIO.value:
                audio_data = message.get("data")
                if audio_data and handler.conversation:  # Check if conversation exists
                    await handler.process_audio(audio_data)
                else:
                    logger.error("Received audio data but conversation not initialized")
                    await websocket.send_json({
                        "type": WebSocketMessageType.ERROR.value,
                        "error": "Conversation not initialized"
                    })
                
            elif message_type == WebSocketMessageType.STOP.value:
                logger.info(f"Stopping conversation for client {client_id}")
                await websocket.send_json({
                    "type": WebSocketMessageType.STOP.value
                })
                break
    
    except WebSocketDisconnect:
        logger.info(f"Client {client_id} disconnected")
    
    except Exception as e:
        logger.error(f"Error in websocket connection for client {client_id}: {e}")
        try:
            await websocket.send_json({
                "type": WebSocketMessageType.ERROR.value,
                "error": str(e)
            })
            await websocket.close(code=1011, reason=str(e))
        except:
            pass
    
    finally:
        # Cleanup
        if handler:
            await conversation_manager.remove_conversation(client_id)

logger.info(f"Set up plivo transfer endpoint at https://{BASE_URL}/plivo/transfer/<call_uuid>/<to_phone>")
@app.get("/plivo/transfer/{call_uuid}/{to_phone}")
async def transfer_call(call_uuid: str, to_phone: str):
    logger.info(f"Transferring call {call_uuid} to {to_phone}")
    plivo_xml_data = "<Response><Dial><Number>{to_phone}</Number></Dial></Response>".format(to_phone=to_phone)
    return Response(content=plivo_xml_data, media_type="application/xml")

@app.on_event("shutdown")
async def shutdown_event():
    telephony_server.shutdown()
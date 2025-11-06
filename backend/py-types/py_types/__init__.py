from enum import Enum
from typing import List, Optional

from pydantic import BaseModel, Field


class LLMType(str, Enum):
    CHATGPT = "CHATGPT"
    CHATGPT4O = "CHATGPT4O"
    CHATGPT41MINI= "CHATGPT41MINI"
    CHATGPT41 = "CHATGPT41"
    LLAMA70B = "LLAMA70B"
    AZUREOPENAI = "AZUREOPENAI"


class TTSType(str, Enum):
    NEETS = "NEETS"
    ELEVENLABS = "ELEVENLABS"
    POLLY = "POLLY"
    GTTS = "GTTS"
    SMALLESTAI = "SMALLEST AI"
    AZURE = "AZURE"


class STTType(str, Enum):
    AZURE = "AZURE"
    DEEPGRAM = "DEEPGRAM"


class TUser(BaseModel):
    uid: str
    name: str
    organisationId: str
    apiKey: str

class FILLERType(str,Enum):
    NONE= "NONE"
    HINDI="HINDI"
    ENGLISH="ENGLISH"


class TCustomer(BaseModel):
    uid: str
    phone: str
    organisationId: str
    name: Optional[str] = Field(default=None)
    addressLine1: Optional[str] = Field(default=None)
    addressLine2: Optional[str] = Field(default=None)


class TOrganisation(BaseModel):
    uid: str
    name: str
    phoneNumbers:List[str]


class TFieldUnfilled(BaseModel):
    name: str


class TField(TFieldUnfilled):
    value: str


class CampaignStatus(str, Enum):
    PENDING = "PENDING"
    COMPLETED = "COMPLETED"


class TCampaign(BaseModel):
    uid: str
    name: str
    createdAt: int
    organisationId: str
    agentId: str
    retryFailedCallsAfter: int
    callIds: List[str]
    status: CampaignStatus
    phone: str


class CallStatus(str, Enum):
    PENDING = "PENDING"
    RINGING = "RINGING"
    ONGOING = "ONGOING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    TRANSFERED = "TRANSFERED"


class TExtractionField(BaseModel):
    name: str
    description: str


class TExtractedField(BaseModel):
    name: str
    value: str | int | bool | float

class TCallType(str, Enum):
    INBOUND = "INBOUND"
    OUTBOUND = "OUTBOUND"

class TCall(BaseModel):
    uid: str
    customerId: str
    campaignId: Optional[str] = Field(default="")
    fromPhone: str
    fields: List[TField]
    organisationId: str
    status: CallStatus
    createdAt: int
    timestamp: Optional[int] = Field(default=None)
    recording: Optional[str] = Field(default=None)
    duration: Optional[int] = Field(default=None)
    transcript: Optional[str] = Field(default=None)
    extractionFieldsValues: Optional[List[TExtractedField]] = Field(default=[])
    agentId: str
    aliasedId: Optional[str] = Field(default=None)
    callbackWebhook: Optional[str] = Field(default=None)
    callType: Optional[TCallType] = Field(default=TCallType.OUTBOUND)


class TCreateCallDTO(BaseModel):
    phoneNo: str
    fields: List[TField]
    agentId: str
    aliasedId: Optional[str] = Field(default=None)
    callbackWebhook: Optional[str] = Field(default=None)



class TransferCall(BaseModel):
    phone: Optional[str] = Field(default=None)
    transferCall: bool

class ParamType(str, Enum):
    string = "string"
    number = "number"
    boolean = "boolean"
    float = "float"

class QueryParam(BaseModel):
    type: ParamType
    description: str 
    param: str
    required: bool

class Header(BaseModel):
    key: str
    value: str

class ExternalAction(BaseModel):
    apiUrl:str
    description:str
    functionName: str
    method: str
    queryParams: list[QueryParam]
    headers: list[Header]
    speak_on_receive: bool
    speak_on_send: bool

class Actions(BaseModel):
    endCall: bool
    externalFunctions: List[ExternalAction]
    transferCall: TransferCall

class TAgent(BaseModel):
    uid: str
    organisationId: str
    name: str
    description: str
    promptTemplate: str
    initialMessage: str
    fields: List[TFieldUnfilled]
    documents: List[str]
    createdAt: int
    llmType: LLMType
    ttsType: TTSType
    ttsVoice: str
    sttType: STTType
    sttLanguageId: str
    ignoreUtterance: Optional[bool] = Field(default=True)
    bgNoise: Optional[bool] = Field(default=False)
    extractionFields: List[TExtractionField]
    fillerWords: FILLERType
    actions: Optional[Actions] = Field(default=None)
    idleTimeout: Optional[int] = Field(default=30)
    modelId: Optional[str] = Field(default=None)
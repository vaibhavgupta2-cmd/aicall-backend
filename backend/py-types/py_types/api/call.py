from py_types import CallStatus, TCall

from .firestore import db

calls_ref = db.collection("calls")
campaign_ref = db.collection("campaigns")

def get_call_from_id(id: str) -> TCall:
    customer = calls_ref.document(id).get().to_dict()
    assert customer is not None
    customer["uid"] = id
    return TCall.model_validate(customer)

def get_retry_call_from_id(id: str) -> TCall:
    customer = calls_ref.document(id).get().to_dict()
    assert customer is not None
    customer["uid"] = id
    customer["status"] = CallStatus.PENDING.value
    return TCall.model_validate(customer)

def get_calls_from_status(status: CallStatus, limit = 1000) -> list[TCall]:
    calls = calls_ref.where("status", "==", status).limit(limit).stream()
    res = []

    for call in calls:
        call_data = call.to_dict()
        print(call_data)
        call_data["uid"] = call.id
        res.append(TCall.model_validate(call_data))
    return res


def get_next_pending_calls(call_id: str,limit: int) -> list[TCall]:
    calls = calls_ref.order_by("uid").start_after({"uid": call_id}).where("status", "==", CallStatus.PENDING).limit(limit).stream()
    res = []

    for call in calls:
        call_data = call.to_dict()
        call_data["uid"] = call.id
        res.append(TCall.model_validate(call_data))
    return res

def get_calls_from_status_and_campaign(status: CallStatus, campaign_id: str, limit=1000) -> list[TCall]:
    calls = calls_ref.where("status", "==", status).where("campaignId", "==", campaign_id).limit(limit).stream()
    res = []

    for call in calls:
        call_data = call.to_dict()
        call_data["status"] = CallStatus.PENDING.value
        call_data["uid"] = call.id
        res.append(TCall.model_validate(call_data))

    return res


# TODO: Use proper type safety here
def update_call(id: str, **kwargs):
    calls_ref.document(id).update(kwargs)


def update_campaign(campaign_id: str, **kwargs):
    campaign_ref.document(campaign_id).update(kwargs)


def create_call(call: TCall) -> TCall:
    call_dict = call.model_dump(exclude_none=True)

    if "uid" in call_dict.keys():
        del call_dict["uid"]

    ref = calls_ref.document()

    ref.create(call_dict)

    call.uid = ref.id

    return TCall.model_validate(call.model_dump())



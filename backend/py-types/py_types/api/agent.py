from py_types import TAgent

from .firestore import db

agents_ref = db.collection("agents")

def get_agent_from_id(id: str) -> TAgent:
    agent = agents_ref.document(id).get().to_dict()
    agent["uid"] = id
    return TAgent.model_validate(agent)
    

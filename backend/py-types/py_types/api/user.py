from py_types import TUser

from .firestore import db

users_ref = db.collection("users")

def get_user_from_id(id: str) -> TUser:
    user = users_ref.document(id).get().to_dict()
    user["uid"] = id
    return TUser.model_validate(user)
    

from py_types import TCustomer

from .firestore import db

customers_ref = db.collection("customers")

def get_customer_from_id(id: str) -> TCustomer:
    customer = customers_ref.document(id).get().to_dict()
    customer["uid"] = id
    return TCustomer.model_validate(customer)
    

def upsert_customer(customer: TCustomer) -> TCustomer:
    # First check if a customer exists
    try:
        customer_dict = customers_ref.document(customer.uid).get().to_dict()
        assert customer_dict
        customer = TCustomer.model_validate(customer)
        return customer
    except:
        customer_dict = customer.model_dump()
        del customer_dict["uid"]

        customer_ref = customers_ref.document(customer.uid)
        customer_ref.set(customer_dict)

        return customer
    
def create_customer(customer: TCustomer) -> TCustomer:
    customer_dict = customer.model_dump()
    del customer_dict["uid"]

    customer_ref = customers_ref.document()
    customer_ref.set(customer_dict)

    customer.uid = customer_ref.id
    return customer

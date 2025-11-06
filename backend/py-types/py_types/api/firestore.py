import firebase_admin
from firebase_admin import credentials, firestore
import os
import json

# print(service_account_string)

# print(service_account)
print("Using service account from environment: ", os.environ.get("ENVIRONMENT") or "production")
if os.environ.get("ENVIRONMENT") != "development":
    # print("Using service account from environment", os.environ["ENVIRONMENT"])

    service_account_string = os.environ["SERVICE_ACCOUNT_JSON"].replace("\}","}").replace('\\"', '"')
    service_account = json.loads(service_account_string)
    service_account["private_key"] = service_account["private_key"].replace("\\n", "\n")
    firebase_admin.initialize_app(credentials.Certificate(service_account))
else:
    firebase_admin.initialize_app(credentials.Certificate("../service-account.json"))

db = firestore.client()

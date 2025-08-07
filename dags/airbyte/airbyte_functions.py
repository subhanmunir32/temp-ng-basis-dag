import os
import requests 
from dotenv import load_dotenv
load_dotenv()

def refresh_airbyte_token():
    url = "https://api.airbyte.com/v1/applications/token"

    payload = {
        "client_id": os.getenv('AIRBYTE_CLIENT_ID'),
        "client_secret":  os.getenv('AIRBYTE_CLIENT_SECRET')
    }
    headers = {
        "accept": "application/json",
        "content-type": "application/json"
    }

    response = requests.post(url, json=payload, headers=headers)
    data = response.json()    
    new_token = data["access_token"]

    if not new_token:
        raise ValueError("No access token in response")
    
    return f'Bearer {new_token}'
    
if __name__ == "__main__":
    try:
        refresh_airbyte_token()
        # print(f"New Airbyte token: {new_token}")
        print("Airbyte token refreshed successfully.")
    except Exception as e:
        print(f"Error refreshing Airbyte token: {e}")
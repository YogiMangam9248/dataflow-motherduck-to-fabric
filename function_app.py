import logging
import azure.functions as func
import requests
import os
import dlt

# -------------------- SETUP --------------------
MD_TOKEN = os.getenv("MOTHERDUCK_TOKEN")
API_TOKEN = os.getenv("FOOTBALL_API_TOKEN")

HEADERS = {"X-Auth-Token": API_TOKEN}

# -------------------- EXTRACTION LOGIC --------------------
def fetch_football_data():
    data = {
        "competitions": requests.get(
            "https://api.football-data.org/v4/competitions", headers=HEADERS
        ).json().get("competitions", []),

        "teams": requests.get(
            "https://api.football-data.org/v4/competitions/2021/teams", headers=HEADERS
        ).json().get("teams", []),

        "matches": requests.get(
            "https://api.football-data.org/v4/competitions/2021/matches", headers=HEADERS
        ).json().get("matches", []),

        "players": []
    }

    # Fetch players for each team
    for team in data["teams"]:
        team_id = team["id"]
        team_detail = requests.get(
            f"https://api.football-data.org/v4/teams/{team_id}", headers=HEADERS
        ).json()
        for player in team_detail.get("squad", []):
            data["players"].append({
                "id": player.get("id"),
                "name": player.get("name"),
                "position": player.get("position"),
                "date_of_birth": player.get("dateOfBirth"),
                "nationality": player.get("nationality"),
                "team_id": team_id
            })

    # Add schema prefix to each table
    data_with_schema = {f"football.{k}": v for k, v in data.items()}
    return data_with_schema

# -------------------- AZURE FUNCTION --------------------
app = func.FunctionApp()

@app.timer_trigger(
    schedule="0 */5 * * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=False
)
def AzureTimerTrigger(myTimer: func.TimerRequest) -> None:
    if myTimer.past_due:
        logging.info("The timer is past due!")

    logging.info("Python timer trigger function executed.")

    # Fetch data and run DLT pipeline
    data = fetch_football_data()
    pipeline = dlt.pipeline(
        pipeline_name="football_pipeline",
        destination="motherduck",
        dataset_name="footy",  
        destination_credentials={"token": MD_TOKEN}
    )
    pipeline.run(data)

    logging.info("Football ETL completed successfully!")

import requests
import dlt


BASE_URL = "https://us-central1-dlthub-analytics.cloudfunctions.net/data_engineering_zoomcamp_api"


@dlt.resource(name="nyc_taxi_trips")
def nyc_taxi_trips():
    """Fetch paginated NYC taxi data from the REST API."""
    page = 1

    while True:
        response = requests.get(BASE_URL, params={"page": page})
        response.raise_for_status()

        data = response.json()

        # Handle either a bare list response or a wrapped {"data": [...]} payload
        if isinstance(data, dict) and "data" in data:
            items = data["data"]
        else:
            items = data

        # Stop when the API returns an empty page
        if not items:
            break

        # Yield the current page (dlt will take care of loading the items)
        yield items

        page += 1


@dlt.source
def taxi_pipeline_rest_api_source():
    """dlt source exposing the NYC taxi REST API resource."""
    return nyc_taxi_trips


pipeline = dlt.pipeline(
    pipeline_name="taxi_pipeline",
    destination="duckdb",
    refresh="drop_sources",
    progress="log",
)


if __name__ == "__main__":
    load_info = pipeline.run(taxi_pipeline_rest_api_source())
    print(load_info)  # noqa: T201


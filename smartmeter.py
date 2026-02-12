import argparse
import json
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

KPA_TO_PSI = 6.895

def parse_json(msg: bytes) -> dict:
    """Pub/Sub message bytes -> dict"""
    s = msg.decode("utf-8")
    return json.loads(s)

def is_valid(rec: dict) -> bool:
    """Reject records with missing measurements (None/null or missing keys)."""
    # Adjust these keys to match your actual message schema
    pressure = rec.get("pressure_kpa", None)
    temp = rec.get("temperature_c", None)

    # reject None / null / missing
    if pressure is None or temp is None:
        return False

    # Optional: reject non-numeric
    try:
        float(pressure)
        float(temp)
    except (TypeError, ValueError):
        return False

    return True

def convert_units(rec: dict) -> dict:
    """Add converted fields."""
    pressure_kpa = float(rec["pressure_kpa"])
    temp_c = float(rec["temperature_c"])

    rec["pressure_psi"] = pressure_kpa / KPA_TO_PSI
    rec["temperature_f"] = (temp_c * 1.8) + 32.0

    return rec

def to_pubsub_bytes(rec: dict) -> bytes:
    return (json.dumps(rec, separators=(",", ":"))).encode("utf-8")

def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--region", default="northamerica-northeast2")
    parser.add_argument("--temp_location", required=True)
    parser.add_argument("--staging_location", required=True)
    parser.add_argument("--input_topic", required=True)   # full topic path
    parser.add_argument("--output_topic", required=True)  # full topic path
    args, beam_args = parser.parse_known_args(argv)

    options = PipelineOptions(
        beam_args,
        project=args.project,
        region=args.region,
        temp_location=args.temp_location,
        staging_location=args.staging_location,
        streaming=True,
        save_main_session=True,
    )
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as p:
        (
            p
            | "ReadFromPubSub" >> beam.io.ReadFromPubSub(topic=args.input_topic)
            | "ParseJSON" >> beam.Map(parse_json)
            | "FilterMissing" >> beam.Filter(is_valid)
            | "ConvertUnits" >> beam.Map(convert_units)
            | "ToBytes" >> beam.Map(to_pubsub_bytes)
            | "WriteToPubSub" >> beam.io.WriteToPubSub(topic=args.output_topic)
        )

if __name__ == "__main__":
    run()

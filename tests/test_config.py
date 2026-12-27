from src.config import Settings, get_settings


def test_default_settings() -> None:
    settings = get_settings()
    assert isinstance(settings, Settings)
    assert settings.kafka_readings_topic == "readings"
    assert settings.kafka_dlq_topic == "dlq"
    assert settings.labsense_db == "labsense"
    assert settings.postgres_dsn.startswith("postgresql://")


def test_src_packages_importable() -> None:
    import src.alert_receiver
    import src.data
    import src.drift
    import src.features
    import src.ingestion
    import src.quality
    import src.serving
    import src.streamer
    import src.training

    assert all(
        mod is not None
        for mod in (
            src.alert_receiver,
            src.data,
            src.drift,
            src.features,
            src.ingestion,
            src.quality,
            src.serving,
            src.streamer,
            src.training,
        )
    )

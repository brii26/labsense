from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    postgres_user: str = "labsense"
    postgres_password: str = "labsense"
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    labsense_db: str = "labsense"
    airflow_db: str = "airflow"
    mlflow_db: str = "mlflow"
    feast_db: str = "feast_online"

    kafka_bootstrap_servers: str = "localhost:19092"
    kafka_readings_topic: str = "readings"
    kafka_dlq_topic: str = "dlq"
    kafka_readings_partitions: int = 6

    data_dir: str = "/data"
    mlflow_tracking_uri: str = "http://localhost:5000"
    alert_receiver_url: str = "http://localhost:8001/alerts/fault"
    alertmanager_url: str = "http://localhost:9093"

    streamer_speed_factor: float = 60.0
    streamer_seed: int = 42

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.labsense_db}"
        )


def get_settings() -> Settings:
    return Settings()

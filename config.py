from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # Confluent Cloud
    confluent_bootstrap_servers: str
    confluent_api_key: str
    confluent_api_secret: str

    # Alpaca
    alpaca_api_key: str
    alpaca_api_secret: str
    alpaca_base_url: str = "https://paper-api.alpaca.markets"

    # OpenAI
    openai_api_key: str = ""

    # App
    symbols: str = "AAPL,NVDA,TSLA,MSFT,GOOGL"
    analysis_interval_seconds: int = 60

    @property
    def symbol_list(self) -> list[str]:
        return [s.strip() for s in self.symbols.split(",")]

    @property
    def kafka_config(self) -> dict:
        return {
            "bootstrap.servers": self.confluent_bootstrap_servers,
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": self.confluent_api_key,
            "sasl.password": self.confluent_api_secret,
        }


settings = Settings()

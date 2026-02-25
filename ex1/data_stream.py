from abc import ABC, abstractmethod
from typing import Any, List, Optional, Dict, Union


class DataStream(ABC):
    def __init__(self, stream_id: str) -> None:
        self.stream_id = stream_id
        self.total_processed = 0

    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        pass

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        if criteria is None:
            return data_batch
        return [data for data in data_batch
                if isinstance(data, str) and criteria in data]

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {
            "stream_id": self.stream_id,
            "total_processed": self.total_processed
        }


class SensorStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id)
        self.stream_type = "Environmental Data"
        print("Initializing Sensor Stream...")
        print(f"Stream ID: {self.stream_id}, Type: {self.stream_type}")

    def process_batch(self, data_batch: List[Any]) -> str:
        batch_length = len(data_batch)
        if batch_length == 0:
            return "Sensor analysis: 0 readings processed\n"
        print(f"Processing sensor batch: {data_batch}")
        temp_data_list = self.filter_data(data_batch, "temp")

        total_temp = 0.0
        temp_count = 0
        for item in temp_data_list:
            if isinstance(item, str) and ":" in item:
                try:
                    _, value = item.split(":", 1)
                    total_temp += float(value)
                    temp_count += 1
                except ValueError:
                    pass
        avg = 0.0
        if 0 < temp_count:
            avg = total_temp / temp_count

        self.total_processed += batch_length
        return (f"Sensor analysis: {batch_length} readings processed, "
                f"avg temp: {avg}°C\n")


class TransactionStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id)
        self.stream_type = "Financial Data"
        print("Initializing Transaction Stream...")
        print(f"Stream ID: {self.stream_id}, Type: {self.stream_type}")

    def process_batch(self, data_batch: List[Any]) -> str:
        batch_length = len(data_batch)
        if batch_length == 0:
            return "Transaction analysis: 0 readings processed\n"
        print("Processing transaction batch:", data_batch)

        buy_list = self.filter_data(data_batch, "buy")
        sell_list = self.filter_data(data_batch, "sell")
        net_flow = 0
        for item in buy_list:
            if isinstance(item, str) and ":" in item:
                _, value = item.split(":", 1)
                net_flow += int(value)
        for item in sell_list:
            if isinstance(item, str) and ":" in item:
                _, value = item.split(":", 1)
                net_flow -= int(value)

        self.total_processed += batch_length
        return (f"Transaction analysis: {batch_length} operations, "
                f"net flow: {net_flow:+} units\n")


class EventStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id)
        self.stream_type = "System Events"
        print("Initializing Event Stream...")
        print(f"Stream ID: {self.stream_id}, Type: {self.stream_type}")

    def process_batch(self, data_batch: List[Any]) -> str:
        batch_length = len(data_batch)
        if batch_length == 0:
            return "Event analysis: 0 readings processed\n"
        print("Processing event batch:", data_batch)

        error_list = self.filter_data(data_batch, "error")
        error_list_length = len(error_list)

        self.total_processed += batch_length
        return (f"Event analysis: {batch_length} events, "
                f"{error_list_length} error detected\n")


class StreamProcessor:
    def __init__(self, streams: Optional[List['DataStream']] = None) -> None:
        if streams is None:
            self.streams: List['DataStream'] = []
        else:
            self.streams: List['DataStream'] = streams

    def process_all(self, data_batch: List[Any]) -> None:
        for stream in self.streams:
            report = stream.process_batch(data_batch)
            print(report)

        print("Batch Results:")
        for stream in self.streams:
            s_type = stream.stream_type
            stats = stream.get_stats()
            count = stats['total_processed']
            print(f"- {s_type} ({stream.stream_id}): {count} items processed")

        print("Stream filtering active: High-priority data only")
        print("All streams processed successfully. Nexus throughput optimal.")


if __name__ == "__main__":
    print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===")

    sensor = SensorStream("SENSOR_001")
    print(sensor.process_batch(["temp:22.5", "humidity:65", "pressure:1013"]))

    transaction = TransactionStream("TRANS_001")
    print(transaction.process_batch(["buy:100", "sell:150", "buy:75"]))

    event = EventStream("EVENT_001")
    print(event.process_batch(["login", "error", "logout"]))

    print("=== Polymorphic Stream Processing ===")
    print("Processing mixed stream types through unified interface...")

    processor = StreamProcessor([sensor, transaction, event])

    mixed_batch = [
        "temp:25.0", "temp:26.5",
        "buy:500", "sell:200", "buy:100", "sell:50",
        "error", "login", "logout"
    ]

    processor.process_all(mixed_batch)

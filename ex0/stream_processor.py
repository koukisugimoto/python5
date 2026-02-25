from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    @abstractmethod
    def process(self, data: Any) -> str:
        pass

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    def format_output(self, result: str) -> str:
        return f"Output: {result}"


class NumericProcessor(DataProcessor):
    def __init__(self):
        print("Initializing Numeric Processor...")

    def process(self, data: Any) -> str:
        data_len = 0
        data_sum = 0

        try:
            for element in data:
                data_len += 1
                data_sum += element
            data_avg = data_sum / data_len
            result = (f"Processed {data_len} numeric values, "
                      f"sum={data_sum}, avg={data_avg}")
            return self.format_output(result)

        except ZeroDivisionError:
            error_msg = "Error: division by zero is prohibited"
            return self.format_output(error_msg)

        except TypeError:
            error_msg = "Error: Invalid data format for NumericProcessor"
            return self.format_output(error_msg)

    def validate(self, data: Any) -> bool:
        if not data:
            return False
        try:
            for element in data:
                _ = element + 0
            return True
        except TypeError:
            return False

    def format_output(self, result: str) -> str:
        return super().format_output(result)


class TextProcessor(DataProcessor):
    def __init__(self):
        print("Initializing Text Processor...")

    def process(self, data: Any) -> str:
        chars = []
        chars_count = 0
        words_count = 1 if data else 0
        try:
            chars += data
            for char in chars:
                chars_count += 1
                if char == " ":
                    words_count += 1
            result = (f"Processed text: {chars_count} "
                      f"characters, {words_count} words")
            return self.format_output(result)

        except TypeError:
            error_msg = "Error: Invalid data format for TextProcessor"
            return self.format_output(error_msg)

    def validate(self, data: Any) -> bool:
        if not data:
            return False
        try:
            for element in data:
                _ = element + "test"
            return True
        except TypeError:
            return False

    def format_output(self, result: str) -> str:
        return super().format_output(result)


class LogProcessor(DataProcessor):
    def __init__(self):
        print("Initializing Log Processor...")

    def process(self, data: Any) -> str:
        try:
            status = ""
            message = ""
            is_status_part = True

            for char in data:
                if char == ":" and is_status_part:
                    is_status_part = False
                    continue
                if is_status_part:
                    status += char
                else:
                    message += char

            if status == "ERROR":
                prefix = "[ALERT]"
            elif status == "INFO":
                prefix = "[INFO]"
            else:
                prefix = f"[{status}]"
            result = f"{prefix} {status} level detected:{message}"
            return self.format_output(result)

        except TypeError:
            error_msg = "Error: Invalid data format for LogProcessor"
            return self.format_output(error_msg)

    def validate(self, data: Any) -> bool:
        if not data:
            return False

        try:
            _ = data + "test"
            has_colon = False
            for char in data:
                if char == ":":
                    has_colon = True
            return has_colon

        except TypeError:
            return False

    def format_output(self, result: str) -> str:
        return super().format_output(result)


if __name__ == "__main__":
    print("CODE NEXUS DATA PROCESSOR FOUNDATION\n")

    num_proc = NumericProcessor()
    test_num = [1, 2, 3, 4, 5]
    print(f"Processing data: {test_num}")
    if num_proc.validate(test_num):
        print("Validation: Numeric data verified")
        print(num_proc.process(test_num))
    print()

    txt_proc = TextProcessor()
    test_txt = "Hello Nexus World"
    print(f"Processing data: \"{test_txt}\"")
    if txt_proc.validate(test_txt):
        print("Validation: Text data verified")
        print(txt_proc.process(test_txt))
    print()

    log_proc = LogProcessor()
    test_log = "ERROR: Connection timeout"
    print(f"Processing data: \"{test_log}\"")
    if log_proc.validate(test_log):
        print("Validation: Log entry verified")
        print(log_proc.process(test_log))
    print()

    print("=== Polymorphic Processing Demo ===")
    print("Processing multiple data types through same interface....")

    processors = [num_proc, log_proc, txt_proc]
    mixed_data = [
        [1, 2, 3],
        "Hello Nexus!",
        "INFO: System ready"
    ]

    for i, data in enumerate(mixed_data, 1):
        for proc in processors:
            if proc.validate(data):
                result_str = proc.process(data)
                print(result_str.replace("Output:", f"Result {i}:"))
                break
    print("\nFoundation systems online. Nexus ready for advanced streams.")

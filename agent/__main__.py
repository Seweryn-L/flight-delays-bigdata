import sys

from agent.ask import ask, report


def main() -> None:
    # python -m agent --raport   -> poranny raport sytuacyjny
    if sys.argv[1:] == ["--raport"]:
        print(report())
        return
    question = " ".join(sys.argv[1:]).strip() or "Dlaczego ATL ma dziś opóźnienia?"
    print(ask(question))


if __name__ == "__main__":
    main()

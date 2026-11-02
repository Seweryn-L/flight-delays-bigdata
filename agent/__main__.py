import sys

from agent.ask import ask


def main() -> None:
    question = " ".join(sys.argv[1:]).strip() or "Dlaczego ATL ma dziś opóźnienia?"
    print(ask(question))


if __name__ == "__main__":
    main()

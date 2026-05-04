# Target script used by dap-cli tests.
# Run under debugpy: python -m debugpy --listen 5679 --wait-for-client tests/fixtures/target.py

def add(a, b):
    result = a + b          # line 6
    return result           # line 7


def main():
    x = 10                  # line 11
    y = 20                  # line 12
    z = add(x, y)           # line 13
    print(f"result={z}")    # line 14
    return z                # line 15


if __name__ == "__main__":
    main()

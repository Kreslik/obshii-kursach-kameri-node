class S3Error(Exception):
    def __init__(self, code, message=""):
        super().__init__(f"S3 operation failed; code: {code}, message: {message}")
        self.code = code

import logging
import time
from .settings import Settings
from .db import Repository
def main():
    db=Repository(Settings().db_dsn)
    while True:
        try:db.recover()
        except Exception:logging.error("recovery_iteration_failed")
        time.sleep(30)
if __name__=="__main__":main()

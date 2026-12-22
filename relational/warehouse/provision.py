"""Create ONLY the isolated A project container and its database roles."""
import argparse
import os
import secrets
import subprocess
import time

from .common import ROOT, load_env


def docker(*args, **kwargs):
    return subprocess.run(["docker",*args],cwd=ROOT,check=True,**kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-only",action="store_true")
    args = parser.parse_args()
    env_path = ROOT / ".env"
    if not env_path.exists():
        values = {key:"Aa9!"+secrets.token_hex(12) for key in
                  ("GS_PASSWORD","LOADER_PASSWORD","READER_PASSWORD")}
        values.update(PGHOST="127.0.0.1",PGPORT="15433",PGDATABASE="postgres",
                      LOADER_USER="a_loader",READER_USER="a_reader")
        env_path.write_text("".join(f"{k}={v}\n" for k,v in values.items()),encoding="utf-8")
        print("Generated local .env credentials (ignored by Git).")
    load_env()
    if args.env_only:
        return
    docker("compose","up","-d")
    command = ["docker","exec","-i","--user","omm",
               "-e","LD_LIBRARY_PATH=/usr/local/opengauss/lib","amazon-movie-a-db",
               "/usr/local/opengauss/bin/gsql","-d","postgres","-p","5432","-v","ON_ERROR_STOP=1"]
    for attempt in range(60):
        result = subprocess.run(command,input="SELECT 1;\n",text=True,capture_output=True)
        if result.returncode == 0:
            break
        if attempt % 10 == 0:
            print("Waiting for openGauss initialization...",flush=True)
        time.sleep(2)
    else:
        raise RuntimeError("Database did not become ready; inspect docker compose logs")
    # Only fixed role names. Existing credentials are never reset silently.
    for name, key in (("a_loader","LOADER_PASSWORD"),("a_reader","READER_PASSWORD")):
        password = os.environ[key].replace("'","''")
        exists = subprocess.run(command,input=f"SELECT rolname FROM pg_roles WHERE rolname='{name}';\n",
                                text=True,capture_output=True,check=True)
        if name not in exists.stdout:
            subprocess.run(command,input=f"CREATE USER {name} WITH PASSWORD '{password}';\n",
                           text=True,check=True,capture_output=True)
    subprocess.run(command,input="GRANT CREATE ON DATABASE postgres TO a_loader;\n",
                   text=True,check=True,capture_output=True)
    print("A database ready at 127.0.0.1:"+os.environ.get('PGPORT','15433')+"; loader and SELECT-only reader roles prepared.")


if __name__ == "__main__":
    main()

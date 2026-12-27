"""Version-specific paired A benchmark; first-version report is preserved."""
import argparse,os,sys
from p4_release import *
from run_p4_service import service_env
os.environ.update(service_env());sys.path.insert(0,str(CODE/'relational'))

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('action',choices=['benchmark','plot']);args=p.parse_args()
    if args.action=='benchmark':
        from warehouse.benchmark import main
    else:
        from warehouse.plot_benchmark import main
    main()

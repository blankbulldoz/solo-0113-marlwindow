import argparse
import json

from marlwindow.server import Server
from marlwindow.service import Service


def main():
    parser = argparse.ArgumentParser(description='运行垩窗还原服务')
    parser.add_argument('--archive', default='.marlwindow/archive')
    parser.add_argument('--state-dir', default=None,
                        help='批准/发布/办结哈希台账的落盘目录（缺省仅保存在进程内存）')
    parser.add_argument('--bind', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8063)
    args = parser.parse_args()
    with Server((args.bind, args.port), Service(args.archive, args.state_dir)) as server:
        print(json.dumps({'port': server.server_port, 'instance': server.service.process.token}),
              flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == '__main__':
    main()

"""复演卷级局部换档闭环（任务 r005 的验收场景）。

默认在独立临时样本上拉起一次性节点；也可用 --url 指向一个刚启动的
全新服务（例如 `python3 -m marlwindow --archive .marlwindow/archive`）：

    python3 -m examples.shelf_shift
    python3 -m examples.shelf_shift --url http://127.0.0.1:8063

场景依次核对：全局 140ms 双卷等待、mosaic 局部切 0（完整读 p95≤45ms）、
ribbon 保持 ≥120ms 冷读、全局新档后旧观察的 409/合法复原区分与作用域隔离、
旧档在途请求跨越两次发布两次复原仍按旧档交付。
"""
import argparse
import json

from examples.client import Client
from examples.workflows import local_node, shelf_shift


def main():
    parser = argparse.ArgumentParser(description='卷级局部发布与复原闭环复演')
    parser.add_argument('--url', default=None,
                        help='指向已运行的全新垩窗节点；缺省则启动一次性临时节点')
    args = parser.parse_args()
    if args.url:
        report = shelf_shift(Client(args.url))
    else:
        with local_node() as client:
            report = shelf_shift(client)
    print(json.dumps({'workflow': 'shelf-shift', **report}, ensure_ascii=False))


if __name__ == '__main__':
    main()

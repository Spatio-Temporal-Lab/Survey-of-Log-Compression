#!/usr/bin/env python3

import argparse
import os

from LogBlock.LogBlock import LogBlock


DATASETS = {
    "HDFS": {
        "format": r"<Year:2><Month:2><Day:2> <Hour:2><Minute:2><Second:2> <Pid> <Level> <Component>: <Content>",
        "regex": [r"blk_-?\d+", r"(\d+\.){3}\d+(:\d+)?"],
    },
    "Hadoop": {
        "format": r"<Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>,<Millisecond:3> <Level> \[<Process>\] <Component>: <Content>",
        "regex": [r"(\d+\.){3}\d+"],
    },
    "Spark": {
        "format": r"<Year:2>/<Month:2>/<Day:2> <Hour:2>:<Minute:2>:<Second:2> <Level> <Component>: <Content>",
        "regex": [r"(\d+\.){3}\d+", r"\b[KGTM]?B\b", r"([\w-]+\.){2,}[\w-]+"],
    },
    "Zookeeper": {
        "format": r"<Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>,<Millisecond:3> - <Level>  \[<Node>:<Component>@<Id>\] - <Content>",
        "regex": [r"(/|)(\d+\.){3}\d+(:\d+)?"],
    },
    "OpenStack": {
        "format": r"nova-<ComponentName>.log(.<Index>)?.<Year1:4>-<Month1:2>-<Day1:2>_<Hour1:2>:<Minute1:2>:<Second1:2> <Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>.<Millisecond:3> <Pid> <Level> <Component> \[<ADDR>\] <Content>",
        "regex": [r"((\d+\.){3}\d+,?)+", r"/.+?\s", r"\d+"],
    },
    "BGL": {
        "format": r"<Label> <Timestamp> <Year1:4>.<Month1:2>.<Day1:2> <Node> <Year:4>-<Month:2>-<Day:2>-<Hour:2>.<Minute:2>.<Second:2>.<Millisecond:6> <NodeRepeat> <Type> <Component> <Level> <Content>",
        "regex": [r"core\.\d+"],
    },
    "HPC": {
        "format": r"<LogId> <Node> <Component> <State> <Time> <Flag> <Content>",
        "regex": [r"=\d+"],
    },
    "Thunderbird": {
        "format": r"<Label> <Timestamp> <DYear:4>.<DMonth:2>.<DDay:2> <User> <Month> <Day> <Hour:2>:<Minute:2>:<Second:2> <Location> <Component>(\[<PID>\])?: <Content>",
        "regex": [r"(\d+\.){3}\d+"],
    },
    "Windows": {
        "format": r"<Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>, <Level>                  <Component>    <Content>",
        "regex": [r"0x.*?\s"],
    },
    "Linux": {
        "format": r"<Month> <Date> <Hour:2>:<Minute:2>:<Second:2> <Level> <Component>(\[<PID>\])?: <Content>",
        "regex": [r"(\d+\.){3}\d+", r"\d{2}:\d{2}:\d{2}"],
    },
    "Mac": {
        "format": r"<Month>  <Date> <Hour:2>:<Minute:2>:<Second:2> <User> <Component>\[<PID>\]( \(<Address>\))?: <Content>",
        "regex": [r"([\w-]+\.){2,}[\w-]+"],
    },
    "Android": {
        "format": r"<Month:2>-<Day:2> <Hour:2>.<Minute:2>.<Second:2>.<Millisecond:3>  <Pid>  <Tid> <Level> <Component>: <Content>",
        "regex": [r"(/[\w-]+)+", r"([\w-]+\.){2,}[\w-]+", r"\b(\-?\+?\d+)\b|\b0[Xx][a-fA-F\d]+\b|\b[a-fA-F\d]{4,}\b"],
    },
    "HealthApp": {
        "format": r"<Year:4><Month:2><Day:2>-<Hour:2>:<Minute:2>:<Second:2>:<Millisecond:3>\|<Component>\|<Pid>\|<Content>",
        "regex": [],
    },
    "Apache": {
        "format": (
            r"\[<Date:3> <Month:3> <Day:2> <Hour:2>:<Minute:2>:<Second:2> "
            r"<Year:4>\] \[<Level>\] <Content>"
        ),
        "regex": [r"(\d+\.){3}\d+"],
    },
    "OpenSSH": {
        "format": r"<Date> <Day> <Hour:2>:<Minute:2>:<Second:2> <Component> sshd\[<Pid>\]: <Content>",
        "regex": [r"(\d+\.){3}\d+", r"([\w-]+\.){2,}[\w-]+"],
    },
    "Proxifier": {
        "format": r"\[<Month:2>.<Day:2> <Hour:2>:<Minute:2>:<Second:2>\] <Program> - <Content>",
        "regex": [r"<\d+\ssec", r"([\w-]+\.)+[\w-]+(:\d+)?", r"\d{2}:\d{2}(:\d{2})*", r"[KGTM]B"],
    },
    "oceanbase": {
        "format": r"\[<Year:4>-<Month:2>-<Day:2> <Hour:2>:<Minute:2>:<Second:2>.<Microsecond:6>\] <Level>  \[<Module>\] <Content>",
        "regex": [r"0x[0-9a-fA-F]+", r"Y[A-Z0-9-]+", r"\b\d+\b"],
    },
}


def main():
    parser = argparse.ArgumentParser(description="Run LogBlock on one log file.")
    parser.add_argument("input", help="Input log file")
    parser.add_argument("output", help="Output directory")
    parser.add_argument("--dataset", choices=DATASETS, default="Apache")
    parser.add_argument(
        "--disable-step",
        type=int,
        choices=range(1, 5),
        help="Disable one LogBlock heuristic (1-4)",
    )
    args = parser.parse_args()

    input_path = os.path.abspath(args.input)
    settings = DATASETS[args.dataset]
    processor = LogBlock(
        log_format=settings["format"],
        indir=os.path.dirname(input_path),
        logName=os.path.basename(input_path),
        outdir=os.path.abspath(args.output),
        rex=settings["regex"],
        disable_step=args.disable_step,
    )
    processor.run()

    with open(input_path, "rb") as input_file:
        input_lines = sum(1 for _ in input_file)
    output_files = [
        os.path.join(processor.savePath, name)
        for name in sorted(os.listdir(processor.savePath))
        if os.path.isfile(os.path.join(processor.savePath, name))
    ]
    output_bytes = sum(os.path.getsize(path) for path in output_files)

    print(f"input_lines={input_lines}")
    print(f"parsed_rows={len(processor.df_log)}")
    print(f"failed_lines={len(processor.failtomatchList)}")
    print(f"output_files={len(output_files)}")
    print(f"output_bytes={output_bytes}")
    for path in output_files:
        print(path)


if __name__ == "__main__":
    main()

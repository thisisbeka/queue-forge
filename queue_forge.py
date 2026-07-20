"""Compare FIFO service capacity using the same arrival trace in every scenario."""
import argparse
import csv
import heapq
import math
import random
from dataclasses import dataclass
from pathlib import Path
from statistics import fmean


@dataclass(frozen=True)
class Job:
    arrival: float
    duration: float


@dataclass(frozen=True)
class Visit:
    job: Job
    server: int | None = None
    start: float | None = None

    @property
    def wait(self):
        return self.start - self.job.arrival if self.start is not None else None

    @property
    def finish(self):
        return self.start + self.job.duration if self.start is not None else None


def generate(count, rate, mean, seed):
    """Arrivals per hour, service times in minutes. Separate random streams."""
    if not 1 <= count <= 200000 or not all(math.isfinite(v) and 1e-6 <= v <= 1e6
                                           for v in (rate, mean)):
        raise ValueError("проверьте число заявок (1…200000) и параметры (0.000001…1000000)")
    arrivals, durations = random.Random(seed), random.Random(seed + 1)
    jobs, time = [], 0.0
    for _ in range(count):
        time += arrivals.expovariate(rate / 60)
        jobs.append(Job(time, durations.expovariate(1 / mean)))
    return jobs


def read_jobs(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.reader(stream, strict=True)
        if next(rows, None) != ["arrival", "duration"]:
            raise ValueError("нужна шапка arrival,duration")
        jobs = []
        for line, row in enumerate(rows, 2):
            if not row:
                continue
            if len(row) != 2 or len(jobs) >= 200000:
                raise ValueError(f"строка {line}: нужны 2 поля и до 200000 заявок на файл")
            jobs.append(Job(*map(float, row)))
        return jobs


def replay(jobs, servers, seats=None):
    """Reserve the earliest available server per accepted job, in arrival order."""
    if not jobs or not 1 <= servers <= 1000 or (seats is not None and seats < 0):
        raise ValueError("нужны заявки, от 1 до 1000 окон и неотрицательный зал ожидания")
    free = [(0.0, i + 1) for i in range(servers)]
    starts = []  # Reserved starts strictly after the current event are waiting jobs.
    visits, peak, clock = [], 0, 0.0
    for job in jobs:
        now, duration = job.arrival, job.duration
        if not clock <= now <= 1e12 or not 0 < duration <= 1e12:
            raise ValueError("нужны упорядоченные моменты ≥ 0 и длительности > 0, до 10¹²")
        clock = now
        while starts and starts[0] <= now:
            heapq.heappop(starts)
        available, server = free[0]
        if available > now and seats is not None and len(starts) >= seats:
            visits.append(Visit(job))
            continue
        start = max(available, now)
        if start + duration <= start:
            raise ValueError("слишком малая длительность для точности шкалы времени")
        heapq.heapreplace(free, (start + duration, server))
        if start > now:
            heapq.heappush(starts, start)
            peak = max(peak, len(starts))
        visits.append(Visit(job, server, start))
    return visits, peak


def percentile(ordered, p):
    return ordered[math.ceil(len(ordered) * p) - 1]


def metrics(visits, peak, servers, sla):
    served = [v for v in visits if v.server is not None]
    waits = sorted(v.wait for v in served)
    horizon = max(v.finish for v in served)
    return {
        "servers": servers, "lost": len(visits) - len(served), "peak": peak,
        "mean": fmean(waits), "p95": percentile(waits, 0.95),
        "sla": 100 * sum(w <= sla for w in waits) / len(visits),
        "busy": 100 * math.fsum(v.job.duration for v in served) / (servers * horizon),
        "avg_queue": math.fsum(waits) / horizon, "horizon": horizon,
    }


def export(path, visits):
    with path.open("w", newline="", encoding="utf-8") as stream:
        out = csv.writer(stream)
        out.writerow(["id", "arrival", "duration", "server", "start", "finish", "wait", "status"])
        for i, v in enumerate(visits, 1):
            out.writerow([i, v.job.arrival, v.job.duration, v.server, v.start, v.finish,
                          v.wait, "served" if v.server else "rejected"])


def main():
    parser = argparse.ArgumentParser(description="Сравнение очередей FIFO. Время в минутах.")
    parser.add_argument("--servers", type=lambda s: [int(n) for n in s.split(",")],
                        default=[1, 2, 3], help="число окон через запятую")
    parser.add_argument("--seats", type=int, help="места в очереди без учёта занятых окон")
    parser.add_argument("--sla", type=float, default=5, help="порог ожидания в минутах")
    parser.add_argument("--log", type=Path, help="сохранить журнал для одного сценария")
    modes = parser.add_subparsers(dest="mode", required=True)
    history = modes.add_parser("replay", help="воспроизвести CSV")
    history.add_argument("input", type=Path)
    simulation = modes.add_parser("simulate", help="сгенерировать случайный поток")
    simulation.add_argument("--count", type=int, default=1000)
    simulation.add_argument("--rate", type=float, default=22, help="поступлений за час")
    simulation.add_argument("--mean", type=float, default=4, help="среднее время обслуживания")
    simulation.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    try:
        if not math.isfinite(args.sla) or args.sla < 0:
            raise ValueError("нужен конечный порог SLA ≥ 0")
        if args.log and len(args.servers) != 1:
            raise ValueError("для --log укажите ровно одно значение --servers")
        if args.mode == "replay":
            if args.log and args.input.resolve() == args.log.resolve():
                raise ValueError("выберите для журнала другой путь")
            jobs = read_jobs(args.input)
        else:
            jobs = generate(args.count, args.rate, args.mean, args.seed)
            print(f"Поток {args.rate:g}/час · обслуживание {args.mean:g} мин · seed {args.seed}")
        print(f"Заявок {len(jobs)} · SLA ≤ {args.sla:g} мин · мест "
              f"{args.seats if args.seats is not None else '∞'}")
        print("Окна   Отказы   Пик  Очередь    Ждать      P95     SLA   Загрузка    Конец")
        for servers in args.servers:
            visits, peak = replay(jobs, servers, args.seats)
            m = metrics(visits, peak, servers, args.sla)
            print("{servers:4} {lost:8} {peak:5} {avg_queue:8.2f} {mean:8.2f} {p95:8.2f}"
                  " {sla:6.1f}% {busy:9.1f}% {horizon:8.2f}".format(**m))
            if args.log:
                export(args.log, visits)
    except (OSError, ValueError, csv.Error) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()

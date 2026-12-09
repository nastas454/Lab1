# Крок 9: FAIL_RATE = 0.15, сценарій Ф2 (main)
- Інтенсивність 44.51 задач/с, генерація 300 с, Ф2 на 150 с
- Створено задач: 13353 (відповіді POST: {202: 13353}); статуси: {'done': 215, 'queued': 13134, 'running': 4}
- Черга після очікування: 13134 у queued; максимум за прогін 13152; спорожніла: НІ

## Перезапуски контейнерів (kubectl get pods)
```
NAME                      READY   STATUS             RESTARTS        AGE     IP            NODE           NOMINATED NODE   READINESS GATES
worker-695c9d795c-6gkwz   0/1     CrashLoopBackOff   5 (2m55s ago)   6m39s   10.244.2.82   kind-worker2   <none>           <none>
worker-695c9d795c-7shcq   0/1     Error              6 (3m13s ago)   6m38s   10.244.2.84   kind-worker2   <none>           <none>
worker-695c9d795c-c7xrd   0/1     Error              6 (3m ago)      6m39s   10.244.1.62   kind-worker    <none>           <none>
worker-695c9d795c-m2l6s   0/1     Error              6 (3m12s ago)   6m39s   10.244.1.61   kind-worker    <none>           <none>
worker-695c9d795c-nwm8b   0/1     Error              6 (3m11s ago)   6m38s   10.244.2.83   kind-worker2   <none>           <none>
```
- Сумарно RESTARTS: 29 (6gkwz=5, 7shcq=6, c7xrd=6, m2l6s=6, nwm8b=6)
- Падінь за журналами (рядки 'FAIL_RATE: task='): 34

## Розподіл задач за attempts
| attempts | status | кількість |
| --- | --- | --- |
| 0 | queued | 13134 |
| 1 | done | 188 |
| 1 | running | 4 |
| 2 | done | 24 |
| 3 | done | 3 |

- Захоплених задач (attempts >= 1): 219; завершених (done + failed): 215
- Частка attempts > 1: 12.3% серед захоплених (27/219), 12.6% серед завершених; очікувана f = 15.0%
- Частка failed: 0.00% серед захоплених (0/219); очікувана f^3 = 0.337%
- Середнє attempts завершених done: 1.140; очікуване 1 / (1 - f) = 1.176
- Задач з більше ніж одним результатом: 0 (рядків у task_results: 215)

## Пропускна здатність
- X за час генерації: 0.66 задач/с; X за весь прогін: 0.59 задач/с
- X(R) без падінь (крок 6): 63.58 задач/с; відношення X / X(R) = 0.010
- Повернень у чергу через lease (журнали): 30; помилок бази/мережі: 0; рядків 'affected rows=0': 0

## Сценарій Ф2
- Воркер: worker-695c9d795c-7shcq; завершено сесій бази: 1 (pid 15812)
- Задача в обробці на момент завершення: 139 (до: attempts=3, token=3)
- Доля задачі: status=done, attempts=3, token=3, завершив/тримає=worker-695c9d795c-7shcq; рядків у task_results: 1
- Рядки журналу воркера (-2...+30 с від завершення сесій):
```
2026-12-08T23:29:01.795818438Z 2026-12-08 23:29:01,795 INFO worker worker-695c9d795c-7shcq: T_poll=50 мс, L=15 с, FAIL_RATE=0.15, q=[0.05; 0.95], захоплення=skip_locked, метрики на :8000
2026-12-08T23:29:01.825000907Z 2026-12-08 23:29:01,824 WARNING lease спливла: task=139 token=2 attempts=2 -> queued
2026-12-08T23:29:01.825054281Z 2026-12-08 23:29:01,824 WARNING lease спливла: task=146 token=1 attempts=1 -> queued
2026-12-08T23:29:01.825110466Z 2026-12-08 23:29:01,824 WARNING lease спливла: task=158 token=1 attempts=1 -> queued
2026-12-08T23:29:01.825166281Z 2026-12-08 23:29:01,824 WARNING lease спливла: task=164 token=1 attempts=1 -> queued
2026-12-08T23:29:01.825182323Z 2026-12-08 23:29:01,825 WARNING lease спливла: task=174 token=1 attempts=1 -> queued
2026-12-08T23:29:01.980107857Z 2026-12-08 23:29:01,979 INFO task=139 token=3 attempts=3 status=done fetch=6.4ms process=77.5ms store=64.2ms
2026-12-08T23:29:02.512147220Z 2026-12-08 23:29:02,511 ERROR FAIL_RATE: task=176 token=1, аварійне завершення
```

## Перевірки
- [OK] задач з більше ніж одним результатом немає
- [OK] сесії бази воркера завершено
- [OK] для задачі Ф2 рівно один результат (або задача ще в черзі)
- [OK] перезапуски контейнерів зафіксовано
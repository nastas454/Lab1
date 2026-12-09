# Крок 8: коректна зупинка воркерів (release0)
- Інтенсивність: 44.51 задач/с, генерація 60 с, rollout restart на 20 с
- SHUTDOWN_TIMEOUT_S: 0.0
- Rollout тривав: 1.8 с
- Створено задач: 2670 (відповіді POST: {202: 2670}); середня швидкість створення 44.52/с
- Статуси задач: {'done': 2670}; результатів у task_results: 2670; черга спорожніла: так

## Коди завершення контейнерів (5 старих подів)
- worker-dcfcb944d-gkbls: exitCode=0, reason=Completed, зупинка за 0.04 с після SIGTERM
- worker-dcfcb944d-nrr9l: exitCode=0, reason=Completed, зупинка за 0.01 с після SIGTERM
- worker-dcfcb944d-rcrkf: exitCode=0, reason=Completed, зупинка за 0.11 с після SIGTERM
- worker-dcfcb944d-rxnln: exitCode=0, reason=Completed, зупинка за 0.02 с після SIGTERM
- worker-dcfcb944d-wlnnv: exitCode=0, reason=Completed, зупинка за 0.10 с після SIGTERM

## Журнали старих подів
- SIGTERM отримано: 5 з 5
- Задач у обробці на момент SIGTERM: 4; з них дозавершено: 0
- Повернуто воркерами в чергу під час зупинки: 4
- Повернень у чергу через lease: 0
- Рядків 'affected rows=0' (втрачені задачі): 0
- Воркерів завершили роботу (рядок 'зупинено'): 5

## База даних
- Задач у статусі failed: 0
- Задач з більше ніж одним результатом: 0
- Задач з attempts > 1: 4; сума (attempts - 1) = 4
    - task=923 attempts=2 token=2 завершив/тримає=worker-dcfcb944d-rxnln
    - task=924 attempts=2 token=2 завершив/тримає=worker-dcfcb944d-rxnln
    - task=925 attempts=2 token=2 завершив/тримає=worker-dcfcb944d-rxnln
    - task=929 attempts=2 token=2 завершив/тримає=worker-66d97d65db-62qvg
- Очікування в черзі started_at - created_at: середнє 0.0735 с, p99 1.1684 с, максимум 1.2873 с

## Перевірки
- [OK] усі контейнери завершились з кодом 0
- [OK] усі створені задачі у статусі done
- [OK] failed = 0
- [OK] рівно один результат на задачу
- [OK] сума (attempts - 1) дорівнює кількості повернень (воркерами + через lease)
- [OK] повернень через lease немає
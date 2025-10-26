package main

import (
    "fmt"
    "sync"
    "time"
)

// worker — это функция, которая запускается в нескольких горутинах
// для параллельной обработки задач из канала jobs. Результаты отправляются в канал results.
func worker(id int, jobs <-chan int, results chan<- int, wg *sync.WaitGroup) {
    defer wg.Done() // Уменьшаем счетчик WaitGroup при завершении

    for job := range jobs { // Читаем задачи из канала, пока он не закрыт
        fmt.Printf("Worker %d started job %d\n", id, job)
        time.Sleep(time.Second) // Имитация тяжелой работы
        fmt.Printf("Worker %d finished job %d\n", id, job)
        results <- job * 2 // Отправляем результат в канал results
    }
}

func main() {
    const numJobs = 5
    const numWorkers = 3

    jobs := make(chan int, numJobs)       // Канал для задач
    results := make(chan int, numJobs)    // Канал для результатов
    var wg sync.WaitGroup                 // Для ожидания завершения workers

    // Запускаем workers
    for w := 1; w <= numWorkers; w++ {
        wg.Add(1)
        go worker(w, jobs, results, &wg)
    }

    // Отправляем задачи в канал
    for j := 1; j <= numJobs; j++ {
        jobs <- j
    }
    close(jobs) // Закрываем канал после отправки всех задач

    // Ждем завершения всех workers
    wg.Wait()
    close(results) // Закрываем канал результатов

    // Читаем результаты
    for result := range results {
        fmt.Println("Result:", result)
    }
}
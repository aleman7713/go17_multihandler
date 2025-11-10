package main

import (
	"fmt"
	"time"
	"sync"
	"math/rand"
)

// Задание
type Job struct {
	ID  int
	URL string
}

// Результат обработки
type Result struct {
	Job      Job
	Status   string
	Duration float64 // Длительность выполнения задания
}

func worker(ch_in <-chan Job, ch_out chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	// Создаём генератор случайных чисел
	rand_source := rand.NewSource(time.Now().UnixNano())
	rng := rand.New(rand_source)

	for job := range ch_in {
		fmt.Printf("Worker обрабатывает задачу № %d\n", job.ID)

		res := Result{
			Job: job,
			Status: "OK",
			Duration: rng.Float64(),
		}

		time.Sleep(time.Duration(res.Duration) * time.Second)
		ch_out <- res
	}
}

func main() {
	fmt.Println("Обработчик запущен …\n")
	var wg sync.WaitGroup

	// Создаём каналы
	jobs := make(chan Job, 1000)
	results := make(chan Result, 1000)

	// запуск воркеров
	worker_count := 5
	for i := 1; i <= worker_count; i++ {
		wg.Add(1)
		go worker(jobs, results, &wg)
	}

	// отправляем задачи
	for j := 1; j <= 20; j++ {
		url := fmt.Sprintf("http://resourse%d", j)
		job := Job {ID: j, URL: url}
		jobs <- job
	}
	close(jobs) // больше задач нет

	// ожидание завершения всех воркеров
	go func() {
		wg.Wait()
		close(results)
	}()

	// Получение результатов
	result := make([]Result, 0, 1000)
	for res := range results {
		result = append(result, res)
		fmt.Println("Получен результат задачи:", res.Job.ID)
	}

	// Обработка результатов
	fmt.Println("\nСписок обработанных URL:")

	job_all := 0    // Общее кол-во задач
	job_ok := 0       // Кол-во успешных задач
	var duration_all float64 = 0     // Общая длительность выполнения задач

	for _, res := range result {

		job_all++;
		if (res.Status == "OK") {
			job_ok++;
			duration_all += res.Duration
		}

		fmt.Printf("Получен результат запроса № %d - %s = %s\n", res.Job.ID, res.Job.URL, res.Status)
	}

	fmt.Println("\nОбщая статистика:")
	fmt.Printf("Количество успешных операций  %d из %d", job_ok, job_all)
	fmt.Printf("\nCреднее время выполнения одной операции  %.3f сек", duration_all / (float64)(job_ok))

	fmt.Println("\n\nОбработчик завершён")
}

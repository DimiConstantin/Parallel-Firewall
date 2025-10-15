// SPDX-License-Identifier: BSD-3-Clause

#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <pthread.h>

#include "ring_buffer.h"
#include "consumer.h"

int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	/* TODO: implement ring_buffer_init */
	ring->data = calloc(1, cap);

	if (!ring->data) {
		printf("ring allocation failed\n");
		return -1;
	}

	ring->cap = cap;
	ring->read_pos = 0;
	ring->write_pos = 0;
	ring->len = 0;
	ring->stop = 0;
	ring->global_timestamp = 0;

	pthread_mutex_init(&ring->mutex, NULL);
	pthread_cond_init(&ring->cond_not_empty, NULL);
	pthread_cond_init(&ring->cond_not_full, NULL);

	return 0;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: implement ring_buffer_enqueue */

	pthread_mutex_lock(&ring->mutex);

	while (ring->len == ring->cap) {
		if (ring->stop) {
			pthread_mutex_unlock(&ring->mutex);
			return -1;
		}
		pthread_cond_wait(&ring->cond_not_full, &ring->mutex);
	}

	ring->len += size;
	memcpy(ring->data + ring->write_pos, data, size);
	ring->write_pos = (ring->write_pos + size) % ring->cap;

	pthread_cond_signal(&ring->cond_not_empty);
	pthread_mutex_unlock(&ring->mutex);

	return 0;
}
ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: Implement ring_buffer_dequeue */
	pthread_mutex_lock(&ring->mutex);

	if (!ring || !data)
		return -1;

	while (ring->len == 0) {
		if (ring->stop) {
			pthread_mutex_unlock(&ring->mutex);
			return -1;
		}
		pthread_cond_wait(&ring->cond_not_empty, &ring->mutex);
	}

	ring->len -= size;
	memcpy(data, ring->data + ring->read_pos, size);
	ring->read_pos = (ring->read_pos + size) % ring->cap;

	unsigned long res = ring->global_timestamp;

	ring->global_timestamp++;

	pthread_cond_signal(&ring->cond_not_full);
	pthread_mutex_unlock(&ring->mutex);

	return res;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_destroy */
	free(ring->data);

	pthread_mutex_destroy(&ring->mutex);
	pthread_cond_destroy(&ring->cond_not_empty);
	pthread_cond_destroy(&ring->cond_not_full);
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */
	pthread_mutex_lock(&ring->mutex);

	ring->stop = 1;
	pthread_cond_broadcast(&ring->cond_not_empty);
	pthread_cond_broadcast(&ring->cond_not_full);

	pthread_mutex_unlock(&ring->mutex);
}

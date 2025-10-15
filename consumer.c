// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"

unsigned long global_timestamp;
pthread_mutex_t timestamp_mutex;
pthread_cond_t timestamp_cond;


void consumer_thread(so_consumer_ctx_t *ctx)
{
	/* TODO: implement consumer thread */
	so_packet_t packet;
	char out_buf[PKT_SZ];

	while (1) {
		ssize_t res = ring_buffer_dequeue(ctx->producer_rb, &packet, sizeof(so_packet_t));

		if (res < 0)
			break;

		so_action_t action = process_packet(&packet);
		unsigned long hash = packet_hash(&packet);
		unsigned long timestamp = packet.hdr.timestamp;

		pthread_mutex_lock(&timestamp_mutex);

		while ((unsigned long)res != global_timestamp)
			pthread_cond_wait(&timestamp_cond, &timestamp_mutex);

		int len = snprintf(out_buf, PKT_SZ, "%s %016lx %lu\n", RES_TO_STR(action), hash, timestamp);

		write(ctx->fd, out_buf, len);

		global_timestamp++;
		pthread_cond_broadcast(&timestamp_cond);
		pthread_mutex_unlock(&timestamp_mutex);
	}
}

int create_consumers(pthread_t *tids,
					 int num_consumers,
					 struct so_ring_buffer_t *rb,
					 const char *out_filename)
{
	pthread_mutex_init(&timestamp_mutex, NULL);
	pthread_cond_init(&timestamp_cond, NULL);
	global_timestamp = 0;

	so_consumer_ctx_t **ctx = calloc(num_consumers, sizeof(so_consumer_ctx_t *));

	DIE(!ctx, "calloc failed\n");

	int fd = open(out_filename, O_CREAT | O_WRONLY | O_TRUNC, 0644);

	DIE(fd < 0, "open failed\n");

	for (int i = 0; i < num_consumers; i++) {
		ctx[i] = calloc(1, sizeof(so_consumer_ctx_t));
		ctx[i]->producer_rb = rb;
		ctx[i]->fd = fd;
		pthread_create(&tids[i], NULL, (void *)&consumer_thread, ctx[i]);
	}

	free(ctx);

	return num_consumers;
}


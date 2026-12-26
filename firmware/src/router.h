#pragma once

#include "stream.h"

#include <stddef.h>
#include <stdint.h>

typedef struct Router Router;

Router *router_create(const LinkOps *link);
void router_destroy(Router *router);

/* One in-flight request per connection. At most 4 connections.
   req_id on the wire is the slot number plus one. */
int router_attach(Router *router, const ByteStream *client);

/* Pump client sockets and the link once. 0 = ok, -1 = the link is dead. */
int router_step(Router *router);

package com.you.minidis.command;

import com.you.minidis.protocol.RespValue;

import java.util.List;

/**
 * Pure command execution contract.
 * Commands receive parsed arguments as byte[] and return a RespValue reply.
 * Never touches sockets or channels directly.
 */
@FunctionalInterface
public interface Command {
    RespValue execute(CommandContext ctx, List<byte[]> args);
}

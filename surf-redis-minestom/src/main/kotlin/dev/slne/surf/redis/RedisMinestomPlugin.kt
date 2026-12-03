package dev.slne.surf.redis

import dev.slne.surf.api.minestom.plugin.SurfMinestomPlugin

/**
 * Starts and stops Redis networking on Minestom, like the Paper and Velocity entry points.
 *
 * [onDisable] has to run: the Netty event loop of [RedisInstance] uses platform threads that are
 * not daemons, so without it the JVM keeps running after the server stopped.
 */
object RedisMinestomPlugin : SurfMinestomPlugin() {
    override suspend fun onLoad() {
        RedisInstance.instance.load()
    }

    override suspend fun onDisable() {
        RedisInstance.instance.disable()
    }
}

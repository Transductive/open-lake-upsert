package openlakeupsert

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentLinkedQueue

private[openlakeupsert] object LakecursorServer {
  def withLakecursor(run: (String, ConcurrentLinkedQueue[JsonNode]) => Unit): Unit = {
    val events = new ConcurrentLinkedQueue[JsonNode]()
    val mapper = new ObjectMapper()
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/api/v1/events", exchange => {
      try {
        events.add(mapper.readTree(exchange.getRequestBody))
        exchange.sendResponseHeaders(204, -1)
      } finally exchange.close()
    })
    server.start()
    try run(s"http://127.0.0.1:${server.getAddress.getPort}", events)
    finally server.stop(0)
  }
}

package com.example.connection_server.handler;

import com.example.connection_server.enums.Type;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.example.connection_server.enums.Type.*;

@Component
public class SignalingHandler extends TextWebSocketHandler {

    // Store active users: username -> WebSocketSession
    private final Map<String, WebSocketSession> activeUsers = new ConcurrentHashMap<>();

    // Store session -> username (for cleanup on disconnect)
    private final Map<String, String> sessionToUsername = new ConcurrentHashMap<>();

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        System.out.println("New WebSocket connection: " + session.getId());
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
        String payload = message.getPayload();
        System.out.println("Received message: " + payload);

        // Parse JSON message
        JsonNode jsonNode = objectMapper.readTree(payload);
        String typeStr = jsonNode.get("type").asText();
        Type type;

        try {
            type = Type.valueOf(typeStr);
        } catch (IllegalArgumentException e) {
            sendError(session, "Unknown message type: " + typeStr);
            return;
        }
        switch (type) {
            case REGISTER:
                handleRegister(session, jsonNode);
                break;

            case CALL:
                handleCall(session, jsonNode);
                break;

            case ANSWER:
                handleAnswer(session, jsonNode);
                break;

            case ICE_CANDIDATE:
                handleIceCandidate(session, jsonNode);
                break;

            case HANGUP:
                handleHangup(session, jsonNode);
                break;

            case REJECT:
                handleReject(session, jsonNode);
                break;

            default:
                sendError(session, "Unknown message type: " + type);
        }
    }

    private void handleRegister(WebSocketSession session, JsonNode jsonNode) throws IOException {
        String username = jsonNode.get("username").asText();

        // Store user
        activeUsers.put(username, session);
        sessionToUsername.put(session.getId(), username);

        System.out.println("User registered: " + username);

        // Send success response
        String response = String.format(
                "{\"type\":\"REGISTER_SUCCESS\",\"username\":\"%s\"}",
                username
        );
        session.sendMessage(new TextMessage(response));
    }

    private void handleCall(WebSocketSession session, JsonNode jsonNode) throws IOException {
        String from = jsonNode.get("from").asText();
        String to = jsonNode.get("to").asText();
        JsonNode offer = jsonNode.get("offer");

        WebSocketSession recipientSession = activeUsers.get(to);

        if (recipientSession != null && recipientSession.isOpen()) {
            // Forward call to recipient
            String message = String.format(
                    "{\"type\":\"INCOMING_CALL\",\"from\":\"%s\",\"offer\":%s}",
                    from,
                    offer.toString()
            );
            recipientSession.sendMessage(new TextMessage(message));
            System.out.println(from + " is calling " + to);
        } else {
            // Recipient offline
            sendError(session, "User " + to + " is offline");
        }
    }

    private void handleAnswer(WebSocketSession session, JsonNode jsonNode) throws IOException {
        String from = jsonNode.get("from").asText();
        String to = jsonNode.get("to").asText();
        JsonNode answer = jsonNode.get("answer");

        WebSocketSession callerSession = activeUsers.get(to);

        if (callerSession != null && callerSession.isOpen()) {
            // Forward answer to caller
            String message = String.format(
                    "{\"type\":\"CALL_ACCEPTED\",\"from\":\"%s\",\"answer\":%s}",
                    from,
                    answer.toString()
            );
            callerSession.sendMessage(new TextMessage(message));
            System.out.println(from + " accepted call from " + to);
        }
    }

    private void handleIceCandidate(WebSocketSession session, JsonNode jsonNode) throws IOException {
        String from = jsonNode.get("from").asText();
        String to = jsonNode.get("to").asText();
        JsonNode candidate = jsonNode.get("candidate");

        WebSocketSession recipientSession = activeUsers.get(to);

        if (recipientSession != null && recipientSession.isOpen()) {
            // Forward ICE candidate
            String message = String.format(
                    "{\"type\":\"ICE_CANDIDATE\",\"from\":\"%s\",\"candidate\":%s}",
                    from,
                    candidate.toString()
            );
            recipientSession.sendMessage(new TextMessage(message));
            System.out.println("ICE candidate from " + from + " to " + to);
        }
    }

    private void handleHangup(WebSocketSession session, JsonNode jsonNode) throws IOException {
        String from = jsonNode.get("from").asText();
        String to = jsonNode.get("to").asText();

        WebSocketSession recipientSession = activeUsers.get(to);

        if (recipientSession != null && recipientSession.isOpen()) {
            // Forward hangup signal
            String message = String.format(
                    "{\"type\":\"HANGUP\",\"from\":\"%s\"}",
                    from
            );
            recipientSession.sendMessage(new TextMessage(message));
            System.out.println(from + " hung up on " + to);
        }
    }

    private void handleReject(WebSocketSession session, JsonNode jsonNode) throws IOException {
        String from = jsonNode.get("from").asText();
        String to = jsonNode.get("to").asText();

        WebSocketSession callerSession = activeUsers.get(to);

        if (callerSession != null && callerSession.isOpen()) {
            // Forward rejection
            String message = String.format(
                    "{\"type\":\"CALL_REJECTED\",\"from\":\"%s\"}",
                    from
            );
            callerSession.sendMessage(new TextMessage(message));
            System.out.println(from + " rejected call from " + to);
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) throws Exception {
        String username = sessionToUsername.get(session.getId());

        if (username != null) {
            activeUsers.remove(username);
            sessionToUsername.remove(session.getId());
            System.out.println("User disconnected: " + username);
        }
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) throws Exception {
        System.err.println("WebSocket error: " + exception.getMessage());
        session.close();
    }

    private void sendError(WebSocketSession session, String errorMessage) throws IOException {
        String message = String.format(
                "{\"type\":\"ERROR\",\"message\":\"%s\"}",
                errorMessage
        );
        session.sendMessage(new TextMessage(message));
    }
}

package com.tickets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.content;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

/** Our clients speak the providers' documented contracts. No network. */
class ClientContractTest {

    RestClient.Builder builder = RestClient.builder();
    MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();

    @Test
    void customerFoundAndNotFound() {
        var customers = new CustomerClient(builder, "http://customers");
        server.expect(requestTo("http://customers/api/v1/customers/CUST-001"))
                .andRespond(withSuccess("""
                        {"customerId":"CUST-001","name":"Customer 001","status":"ACTIVE"}""", MediaType.APPLICATION_JSON));
        server.expect(requestTo("http://customers/api/v1/customers/CUST-999"))
                .andRespond(withStatus(HttpStatus.NOT_FOUND).contentType(MediaType.APPLICATION_JSON)
                        .body("{\"error\":\"Customer not found: CUST-999\"}"));

        assertThat(customers.get("CUST-001").status()).isEqualTo("ACTIVE");
        assertThatThrownBy(() -> customers.get("CUST-999"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.NOT_FOUND))
                .hasMessage("Customer not found: CUST-999");
    }

    @Test
    void reserveSendsPartnerAndOperationIdAndSurfacesProviderConflicts() {
        var events = new EventsClient(builder, "http://events", "COMPANY-XX");
        server.expect(requestTo("http://events/api/v1/events/EVENT-001/reservations"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(content().json("""
                        {"customerId":"CUST-001","ticketId":"TKT-042","partnerId":"COMPANY-XX","operationId":"op-1"}"""))
                .andRespond(withStatus(HttpStatus.CREATED).contentType(MediaType.APPLICATION_JSON).body("""
                        {"reservationId":"RES-a1b2c3d4","eventId":"EVENT-001","ticketId":"TKT-042","customerId":"CUST-001","status":"CONFIRMED"}"""));
        server.expect(requestTo("http://events/api/v1/events/EVENT-001/reservations"))
                .andRespond(withStatus(HttpStatus.CONFLICT).contentType(MediaType.APPLICATION_JSON)
                        .body("{\"status\":409,\"error\":\"Conflict\",\"message\":\"Ticket already reserved: TKT-042\"}"));

        assertThat(events.reserve("EVENT-001", "CUST-001", "TKT-042", "op-1").reservationId()).isEqualTo("RES-a1b2c3d4");
        assertThatThrownBy(() -> events.reserve("EVENT-001", "CUST-002", "TKT-042", "op-2"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.CONFLICT))
                .hasMessage("Ticket already reserved: TKT-042");
        server.verify();
    }

    @Test
    void cancelUsesDeleteAndReportsMissingReservation() {
        var events = new EventsClient(builder, "http://events", "COMPANY-XX");
        server.expect(requestTo("http://events/api/v1/events/EVENT-001/reservations/RES-1"))
                .andExpect(method(HttpMethod.DELETE))
                .andRespond(withSuccess());
        server.expect(requestTo("http://events/api/v1/events/EVENT-001/reservations/RES-xyz"))
                .andRespond(withStatus(HttpStatus.NOT_FOUND).contentType(MediaType.APPLICATION_JSON)
                        .body("{\"status\":404,\"error\":\"Not Found\",\"message\":\"Reservation not found: RES-xyz\"}"));

        events.cancel("EVENT-001", "RES-1");
        assertThatThrownBy(() -> events.cancel("EVENT-001", "RES-xyz")).hasMessage("Reservation not found: RES-xyz");
    }

    @Test
    void availabilityReturnsRawJsonUntouchedAndMaps404() {
        var events = new EventsClient(builder, "http://events", "COMPANY-XX");
        String payload = """
                {"eventId":"EVENT-001","totalCapacity":100,"availableTickets":73,"availableTicketIds":["TKT-001"],"extraField":"preserved"}""";
        server.expect(requestTo("http://events/api/v1/events/EVENT-001/availability"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withSuccess(payload, MediaType.APPLICATION_JSON));
        server.expect(requestTo("http://events/api/v1/events/EVENT-999/availability"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withStatus(HttpStatus.NOT_FOUND).contentType(MediaType.APPLICATION_JSON)
                        .body("{\"status\":404,\"error\":\"Not Found\",\"message\":\"Event not found: EVENT-999\"}"));

        assertThat(new String(events.availability("EVENT-001"))).isEqualTo(payload);
        assertThatThrownBy(() -> events.availability("EVENT-999"))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.NOT_FOUND))
                .hasMessage("Event not found: EVENT-999");
        server.verify();
    }
}

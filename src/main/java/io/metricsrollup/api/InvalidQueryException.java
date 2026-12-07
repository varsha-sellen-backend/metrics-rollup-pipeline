package io.metricsrollup.api;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.ErrorResponseException;

/** A query the API refuses. Rendered as an RFC 7807 {@code application/problem+json} response. */
class InvalidQueryException extends ErrorResponseException {

    InvalidQueryException(String detail) {
        super(HttpStatus.BAD_REQUEST, problem(detail), null);
    }

    private static ProblemDetail problem(String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, detail);
        problem.setTitle("Invalid query");
        return problem;
    }
}

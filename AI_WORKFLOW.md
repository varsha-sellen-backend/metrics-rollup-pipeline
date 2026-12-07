# AI workflow

How AI was used during the project, where it made mistakes, and how I
handled them. I retained ownership of the technical decisions, design,
implementation, and validation throughout. AI was used as an assistant
to speed up development, explore alternatives, and help with specific
coding tasks --- not as the decision-maker or primary owner of the
codebase.

## Process

1.  **Specification first:** I defined the requirements and wrote the
    specifications in `specs/`, reviewing and refining them before
    implementation.
2.  **Project instructions:** I created and maintained `CLAUDE.md` to
    establish the repository rules, coding conventions, architectural
    constraints, and expectations for AI assistance.
3.  **Technical planning:** I drove the technical design and created
    `docs/PLAN.md`. I reviewed and agreed on the implementation approach
    before proceeding with code.
4.  **Implementation ownership:** I made the technical decisions and
    wrote the majority of the code myself. I used AI selectively for
    implementation assistance, exploring alternatives, reviewing
    approaches, and handling specific coding tasks.
5.  **Incremental development:** I implemented the requirements one
    criterion at a time, validating each part against the specification
    and the expected behaviour.
6.  **Code ownership and review:** I reviewed every change and diff,
    challenged suggestions that did not fit the requirements, and made
    the final decisions about what to keep, modify, or discard.
7.  **Validation:** I ran the tests, investigated failures, checked
    behaviour against the specification, and made sure the
    implementation was correct rather than simply accepting passing
    AI-generated tests.

## Mistakes log

  ----------------------------------------------------------------------------------------------------
  Date         What the AI did           How it was caught            Fix
  ------------ ------------------------- ---------------------------- --------------------------------
  2026-12-07   The initial version of    I checked the test assertion I changed the test to wait until
               `ScalingIT` started       and found that instance B    both instances owned partitions
               instance B and sent data  had not processed any        before sending the second half
               immediately. Instance A   records.                     of the data.
               drained everything before                              
               the rebalance completed,                               
               so B did no work and the                               
               test did not actually                                  
               verify two-instance                                    
               processing.                                            

  2026-12-07   The tests for criteria 6  While reviewing the tests, I I performed a mutation check on
               and 7 passed on their     questioned whether they      the crash test by disabling seek
               first run because the     genuinely demonstrated the   and skip, confirming that the
               existing crash-safety     expected behaviour or simply test failed. I also strengthened
               design (synchronous batch passed because of the        the scaling test to assert that
               listener and locked       existing implementation.     both instances actually
               offset rows) already                                   processed records.
               covered those scenarios.                               

  2026-12-07   The initial specification I checked the real           I corrected the specification
               and test assumed that the `/actuator/prometheus`       and test to use
               Kafka client exposed      output after                 `records_lag_max`. I also
               per-partition             `ObservabilityIT` failed.    identified that per-partition
               `records_lag` through                                  lag could be obtained through an
               Micrometer. The actual                                 external exporter such as
               metrics exposed only                                   kafka-exporter.
               `records_lag_max` per                                  
               consumer.                                              

  2026-12-07   The metrics test          The integration test exposed I investigated the test
               initially returned 404    the missing endpoint.        configuration and added
               for                                                    `@AutoConfigureObservability`,
               `/actuator/prometheus`.                                since Spring Boot disables
                                                                      metric exporters in tests by
                                                                      default.

  2026-12-07   The initial               I ran the full               I changed the assertion to
               `ApplicationStartsIT`     `./mvnw verify` suite and    verify that the required tables
               asserted that the         caught the difference        exist rather than assuming they
               database tables were      between isolated and         are empty.
               empty. This worked in     shared-container execution.  
               isolation but failed when                              
               the complete test suite                                
               ran because all test                                   
               classes shared the same                                
               PostgreSQL container.                                  
  ----------------------------------------------------------------------------------------------------

The important distinction is that AI suggestions were treated as
proposals, not instructions. I was responsible for identifying
weaknesses, questioning test coverage, validating assumptions against
actual runtime behaviour, and deciding the final implementation.

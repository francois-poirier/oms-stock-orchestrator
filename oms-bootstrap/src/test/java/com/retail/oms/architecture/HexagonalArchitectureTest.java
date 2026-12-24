package com.retail.oms.architecture;

import com.retail.oms.application.exception.TransientFailureException;
import com.retail.oms.domain.exception.DomainException;
import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import org.jspecify.annotations.NullMarked;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.web.bind.annotation.RestController;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;

import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.methods;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noFields;
import static com.tngtech.archunit.library.Architectures.layeredArchitecture;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;
import static org.assertj.core.api.Assertions.assertThat;

/** Executable form of the "Architecture Enforcement" section of the technical specification. */
@AnalyzeClasses(packages = "com.retail.oms", importOptions = ImportOption.DoNotIncludeTests.class)
class HexagonalArchitectureTest {
    private static final String DOMAIN = "com.retail.oms.domain..";
    private static final String APPLICATION = "com.retail.oms.application..";
    private static final String INFRASTRUCTURE = "com.retail.oms.infrastructure..";
    private static final String PORT_IN = "com.retail.oms.application.port.in..";
    private static final String PORT_OUT = "com.retail.oms.application.port.out..";
    private static final String SERVICE = "com.retail.oms.application.service..";

    /**
     * ArchUnit only logs a warning for bytecode it cannot read, which would leave the rules checking nothing.
     */
    @ArchTest
    static void everyLayerIsActuallyImported(JavaClasses classes) {
        for (String layer : new String[]{"domain", "application", "infrastructure", "bootstrap"}) {
            assertThat(classes.stream().filter(c -> c.getPackageName().startsWith("com.retail.oms." + layer)))
                    .as("classes imported from %s", layer).isNotEmpty();
        }
    }

    // --- dependency direction

    @ArchTest
    static final ArchRule dependenciesPointInward = layeredArchitecture().consideringOnlyDependenciesInLayers()
            .layer("Domain").definedBy(DOMAIN)
            .layer("Application").definedBy(APPLICATION)
            .layer("Infrastructure").definedBy(INFRASTRUCTURE)
            .layer("Bootstrap").definedBy("com.retail.oms", "com.retail.oms.bootstrap..")
            .whereLayer("Bootstrap").mayNotBeAccessedByAnyLayer()
            .whereLayer("Infrastructure").mayOnlyBeAccessedByLayers("Bootstrap")
            .whereLayer("Application").mayOnlyBeAccessedByLayers("Infrastructure", "Bootstrap");

    /** An allow-list, so that a new framework is rejected without anyone having to extend a deny-list. */
    @ArchTest
    static final ArchRule domainIsPureJava = classes().that().resideInAPackage(DOMAIN)
            .should().onlyDependOnClassesThat().resideInAnyPackage(DOMAIN, "java..", "org.jspecify..");

    @ArchTest
    static final ArchRule applicationIsFrameworkFree = classes().that().resideInAPackage(APPLICATION)
            .should().onlyDependOnClassesThat().resideInAnyPackage(APPLICATION, DOMAIN, "java..", "org.jspecify..");

    @ArchTest
    static final ArchRule packagesAreFreeOfCycles = slices().matching("com.retail.oms.(*).(**)").should().beFreeOfCycles();

    @ArchTest
    static final ArchRule adaptersDoNotKnowEachOther = slices().matching("com.retail.oms.infrastructure.(*)..")
            .should().notDependOnEachOther();

    // --- ports and use cases

    @ArchTest
    static final ArchRule useCasesAreInterfaces = classes().that().resideInAPackage(PORT_IN)
            .and().haveSimpleNameEndingWith("UseCase").should().beInterfaces();

    @ArchTest
    static final ArchRule outboundPortsAreInterfaces = classes().that().resideInAPackage(PORT_OUT)
            .and().areTopLevelClasses().and().doNotHaveSimpleName("package-info")
            .should().beInterfaces().andShould().haveSimpleNameEndingWith("Port");

    @ArchTest
    static final ArchRule servicesImplementInboundPorts = classes().that().resideInAPackage(SERVICE)
            .and().haveSimpleNameEndingWith("Service").should().implement(resideInAnyPackage(PORT_IN));

    @ArchTest
    static final ArchRule adaptersReachServicesOnlyThroughPorts = noClasses().that().resideInAPackage(INFRASTRUCTURE)
            .should().dependOnClassesThat().resideInAPackage(SERVICE);

    @ArchTest
    static final ArchRule outboundAdaptersImplementPorts = classes().that().resideInAnyPackage(
                    "..infrastructure.persistence..", "..infrastructure.redis..", "..infrastructure.sourcing..")
            .and().areMetaAnnotatedWith(org.springframework.stereotype.Component.class)
            .should().implement(resideInAnyPackage(PORT_OUT));

    // --- driving adapters

    @ArchTest
    static final ArchRule controllersUseInboundPortsOnly = noClasses().that().areAnnotatedWith(RestController.class)
            .should().dependOnClassesThat(resideInAnyPackage(PORT_OUT, "org.springframework.jdbc..",
                    "org.springframework.data..", "org.springframework.kafka.."));

    @ArchTest
    static final ArchRule listenersCallUseCases = classes().that(containKafkaListeners())
            .should().dependOnClassesThat(resideInAnyPackage(PORT_IN)
                    .and(DescribedPredicate.describe("are use cases", c -> c.getSimpleName().endsWith("UseCase"))));

    @ArchTest
    static final ArchRule listenersDoNotTouchStorage = noClasses().that(containKafkaListeners())
            .should().dependOnClassesThat().resideInAnyPackage("org.springframework.jdbc..", "org.springframework.data..");

    /** Every consumer needs retries and a dead-letter topic (FR-EVT-004, FR-EVT-005). */
    @ArchTest
    static final ArchRule listenersRetryWithoutBlocking = methods().that().areAnnotatedWith(KafkaListener.class)
            .should().beMetaAnnotatedWith(org.springframework.kafka.annotation.RetryableTopic.class);

    /** Events leave through the outbox; a direct send would reintroduce the dual write. */
    @ArchTest
    static final ArchRule nobodySendsToKafkaDirectly = noClasses().should().dependOnClassesThat()
            .haveNameMatching("org\\.springframework\\.kafka\\.core\\.Kafka(Template|Operations)"
                    + "|org\\.apache\\.kafka\\.clients\\.producer\\..*");

    @ArchTest
    static final ArchRule technologiesStayInTheirAdapter = noClasses()
            .that().resideOutsideOfPackages("..infrastructure.persistence..", "..infrastructure.sourcing..",
                    "..infrastructure.scheduling..", "..infrastructure.observability..")
            .should().dependOnClassesThat().resideInAPackage("org.springframework.jdbc..");

    // --- conventions

    /** Reservation deadlines are judged by database time only (BR-012). */
    @ArchTest
    static final ArchRule coreNeverReadsTheSystemClock = noClasses().that().resideInAnyPackage(DOMAIN, APPLICATION)
            .should().callMethod(Instant.class, "now")
            .orShould().callMethod(LocalDateTime.class, "now")
            .orShould().callMethod(OffsetDateTime.class, "now")
            .orShould().callMethod(ZonedDateTime.class, "now")
            .orShould().callMethod(System.class, "currentTimeMillis")
            .orShould().dependOnClassesThat().areAssignableTo(Clock.class);

    @ArchTest
    static final ArchRule domainObjectsAreImmutable = fields().that().areDeclaredInClassesThat()
            .resideInAPackage(DOMAIN).should().beFinal();

    @ArchTest
    static final ArchRule dependenciesAreInjectedByConstructor = noFields().should()
            .beAnnotatedWith(org.springframework.beans.factory.annotation.Autowired.class)
            .orShould().beAnnotatedWith(org.springframework.beans.factory.annotation.Value.class);

    @ArchTest
    static final ArchRule coreExceptionsAreClassified = classes().that()
            .resideInAnyPackage("..domain.exception..", "..application.exception..")
            .and().areAssignableTo(Throwable.class)
            .should().beAssignableTo(DomainException.class).orShould().beAssignableTo(TransientFailureException.class);

    @ArchTest
    static final ArchRule bootstrapHoldsOnlyWiring = classes().that().resideInAPackage("com.retail.oms.bootstrap..")
            .and().areNotAnnotatedWith(NullMarked.class)
            .should().beAnnotatedWith(org.springframework.context.annotation.Configuration.class)
            .orShould().beAnnotatedWith(ConfigurationProperties.class);

    @ArchTest
    static final ArchRule packagesAreNullMarked = classes().that().resideInAnyPackage(DOMAIN, APPLICATION, INFRASTRUCTURE)
            .should(liveInANullMarkedPackage());

    private static DescribedPredicate<JavaClass> containKafkaListeners() {
        return DescribedPredicate.describe("contain Kafka listeners", c -> c.getMethods().stream()
                .anyMatch(m -> m.isAnnotatedWith(KafkaListener.class)));
    }

    private static ArchCondition<JavaClass> liveInANullMarkedPackage() {
        return new ArchCondition<>("live in a @NullMarked package") {
            @Override
            public void check(JavaClass item, ConditionEvents events) {
                boolean marked = item.getPackage().isAnnotatedWith(NullMarked.class);
                events.add(new SimpleConditionEvent(item, marked, item.getName() + " is in a package "
                        + (marked ? "with" : "without") + " @NullMarked"));
            }
        };
    }
}

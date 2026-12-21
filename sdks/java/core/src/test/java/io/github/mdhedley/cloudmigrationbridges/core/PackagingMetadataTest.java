package io.github.mdhedley.cloudmigrationbridges.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

class PackagingMetadataTest {
    private static final List<String> MODULES = List.of(
            "core",
            "aws-dynamodb",
            "aws-s3-advanced",
            "aws-sqs-sns",
            "azure-blob-storage",
            "azure-cosmos-nosql",
            "azure-servicebus-queues",
            "secrets-config-kms");

    private static Document parseXml(Path path) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        return factory.newDocumentBuilder().parse(path.toFile());
    }

    private static String directChildText(Element parent, String tagName) {
        NodeList children = parent.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            if (children.item(i) instanceof Element elem && tagName.equals(elem.getLocalName())) {
                return elem.getTextContent().trim();
            }
        }
        return null;
    }

    private static Element directChildElement(Element parent, String tagName) {
        NodeList children = parent.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            if (children.item(i) instanceof Element elem && tagName.equals(elem.getLocalName())) {
                return elem;
            }
        }
        return null;
    }

    @Test
    void parentAndModulePomsAlignAtVersion052OrHigher() throws Exception {
        Path javaRoot = Path.of("..").toAbsolutePath().normalize();
        Document parentDoc = parseXml(javaRoot.resolve("pom.xml"));
        String parentVersion = directChildText(parentDoc.getDocumentElement(), "version");
        assertNotNull(parentVersion, "Parent pom.xml must declare <version>");

        String[] parts = parentVersion.split("\\.");
        assertEquals(3, parts.length, "Expected X.Y.Z semver version, got " + parentVersion);
        int major = Integer.parseInt(parts[0]);
        int minor = Integer.parseInt(parts[1]);
        int patch = Integer.parseInt(parts[2]);
        assertTrue(
                major > 0 || minor > 5 || (minor == 5 && patch >= 2),
                "Expected Java SDK version >= 0.5.2, got " + parentVersion);

        for (String module : MODULES) {
            Document modDoc = parseXml(javaRoot.resolve(module).resolve("pom.xml"));
            Element parentElem = directChildElement(modDoc.getDocumentElement(), "parent");
            assertNotNull(parentElem, module + "/pom.xml must declare <parent>");
            String modParentVersion = directChildText(parentElem, "version");
            assertEquals(
                    parentVersion,
                    modParentVersion,
                    module + "/pom.xml parent version must match parent pom.xml");
        }
    }
}

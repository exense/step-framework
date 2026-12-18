package step.core.collections.inmemory;

import org.junit.Test;
import step.core.accessors.AbstractOrganizableObject;
import step.core.collections.AbstractCollectionTest;
import step.core.collections.Collection;
import step.core.collections.Filters;

import java.util.List;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class InMemoryCollectionTest extends AbstractCollectionTest {

    public InMemoryCollectionTest() {
        super(new InMemoryCollectionFactory(new Properties()));
    }

    @Test
    public void aCollectionRequestedWithAnExtendedClassReturnsObjectsOfThatClass() {
        InMemoryCollectionFactory factory = new InMemoryCollectionFactory(new Properties());
        AbstractOrganizableObject stored = new AbstractOrganizableObject();
        stored.addAttribute(AbstractOrganizableObject.NAME, "stored");
        factory.getCollection("records", AbstractOrganizableObject.class).save(stored);

        Collection<ExtendedRecord> extendedCollection = factory.getCollection("records", ExtendedRecord.class);
        List<ExtendedRecord> records = extendedCollection.find(Filters.empty(), null, null, null, 0).toList();

        assertEquals(1, records.size());
        ExtendedRecord record = records.get(0);
        assertEquals(stored.getId(), record.getId());
        assertEquals("stored", record.getAttribute(AbstractOrganizableObject.NAME));
        assertNull(record.getDetails());
    }

    /**
     * A record with more information than the stored object, as the tables use
     */
    public static class ExtendedRecord extends AbstractOrganizableObject {

        private String details;

        public String getDetails() {
            return details;
        }

        public void setDetails(String details) {
            this.details = details;
        }
    }

}
